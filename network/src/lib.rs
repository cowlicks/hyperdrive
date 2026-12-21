//! Find the peers of hyperdrives on the DHT, and replicate with them. One [`Network`] serves every
//! drive in a [`Corestore`]: each drive joins its own topic, and every connection replicates the
//! whole store, as JS Corestore does.

mod drive_key;

use std::{convert::Infallible, net::SocketAddr, sync::Mutex, time::Duration};

use corestore::Corestore;
use futures::{StreamExt, stream::FuturesUnordered};
use hypercore_protocol::discovery_key;
use hyperswarm::{DhtConfig, JoinOpts, Swarm, Topic};
use tracing::{debug, warn};

pub use drive_key::{DriveKey, NotADriveKey};

/// How often to look for peers again while there are none. The swarm itself does so only every 10
/// minutes, which is long to wait for someone who starts sharing just after we first looked.
const LOOK_AGAIN_AFTER: Duration = Duration::from_secs(15);

/// What can go wrong on the network.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No DHT node answered, so no peers can be found.
    #[error("could not reach the network that peers are found through: {0}")]
    Unreachable(#[source] hyperswarm::Error),
    /// The swarm failed.
    #[error(transparent)]
    Swarm(#[from] hyperswarm::Error),
    /// The swarm stopped giving connections.
    #[error("the network stopped")]
    Stopped,
}

/// How a drive takes part in its topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Let peers find us.
    Share,
    /// Find peers, without being found.
    Download,
    /// Both.
    Seed,
}

impl Role {
    fn join_opts(self) -> JoinOpts {
        match self {
            Role::Share => JoinOpts::Server,
            Role::Download => JoinOpts::Client,
            Role::Seed => JoinOpts::Both,
        }
    }
}

/// A swarm on the DHT, and the topics it has joined.
pub struct Network {
    swarm: Swarm,
    joined: Mutex<Vec<(Topic, Role)>>,
}

impl Network {
    /// Join the DHT, through `bootstrap` if given, otherwise through the public bootstrap nodes.
    pub async fn connect(bootstrap: Option<SocketAddr>) -> Result<Self, Error> {
        let config = match bootstrap {
            Some(address) => DhtConfig::default().add_bootstrap_node(address),
            None => DhtConfig::default(),
        };
        let swarm = Swarm::new(config).await?;
        let bootstrapped = swarm.bootstrap().await;
        bootstrapped.map_err(|error| Error::Unreachable(error.into()))?;
        Ok(Self {
            swarm,
            joined: Mutex::default(),
        })
    }

    /// Find the peers of the drive with this key, or be found by them, as `role` says.
    pub fn join(&self, key: &DriveKey, role: Role) {
        // A hash of the key, so that the network does not learn the key itself.
        let topic = Topic(discovery_key(&key.0));
        self.swarm.join(topic, role.join_opts());
        let mut joined = self
            .joined
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        joined.retain(|(joined_topic, _)| *joined_topic != topic);
        joined.push((topic, role));
    }

    /// Wait until the first round of announcing ourselves and looking for peers is done.
    pub async fn joined(&self) -> Result<(), Error> {
        Ok(self.swarm.flush().await?)
    }

    /// Do `work` while replicating `store` with every peer found. Nothing happens on the network
    /// except during this.
    pub async fn replicate_during<T, E: From<Error>>(
        &self,
        store: &Corestore,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        tokio::select! {
            result = work => result,
            result = self.replicate(store) => match result? {},
            never = self.keep_looking_for_peers() => match never {},
        }
    }

    async fn replicate(&self, store: &Corestore) -> Result<Infallible, Error> {
        let mut connections = self.swarm.connections();
        let mut replications = FuturesUnordered::new();
        loop {
            tokio::select! {
                connection = connections.next() => match connection {
                    Some(Ok(event)) => {
                        debug!(peer = ?event.remote_public_key, "connected");
                        replications.push(store.replicate(event.connection));
                    }
                    Some(Err(error)) => warn!(%error, "a connection failed"),
                    None => return Err(Error::Stopped),
                },
                // One peer going away is no concern of the others.
                Some(ended) = replications.next() => debug!(?ended, "disconnected"),
            }
        }
    }

    /// While there are no peers at all, look again for those of every topic we look for peers in.
    /// The swarm does not say which topic a peer came from, so one drive with peers stops this for
    /// all of them.
    async fn keep_looking_for_peers(&self) -> Infallible {
        loop {
            tokio::time::sleep(LOOK_AGAIN_AFTER).await;
            if self.swarm.connections_count() > 0 {
                continue;
            }
            let joined = self
                .joined
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            for (topic, role) in joined.iter().filter(|(_, role)| *role != Role::Share) {
                debug!(?topic, "no peers, looking again");
                self.swarm.join(*topic, role.join_opts());
            }
        }
    }
}
