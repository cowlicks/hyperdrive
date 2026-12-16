//! Paths in a drive: absolute, separated by '/', and without a trailing one.
use crate::{Error, Result};

/// `path` relative to the root, in the form entries are stored under. JS
/// `unixPathResolve('/', path)`, except that a leading `C:` or URL scheme is not removed, and that
/// the root is the empty string, so that everything in a folder starts with `{folder}/`.
pub(crate) fn normalize(path: &str) -> Result<String> {
    let mut names = vec![];
    for name in path.split(['/', '\\']) {
        match name {
            "" | "." => {}
            ".." => {
                names
                    .pop()
                    .ok_or_else(|| Error::PathOutsideDrive(path.into()))?;
            }
            name => names.push(name),
        }
    }
    Ok(names.iter().flat_map(|name| ["/", name]).collect())
}

/// Fails for the root, which cannot be a file.
pub(crate) fn normalize_file_path(path: &str) -> Result<String> {
    let normalized = normalize(path)?;
    if normalized.is_empty() {
        return Err(Error::RootIsNotAFile);
    }
    Ok(normalized)
}

/// The path that a symlink at `link_path` to `target` leads to. JS
/// `unixPathResolve(link_path, target)`, where a relative `target` starts from the link itself.
pub(crate) fn resolve_symlink(link_path: &str, target: &str) -> Result<String> {
    if target.starts_with(['/', '\\']) {
        return normalize_file_path(target);
    }
    normalize_file_path(&format!("{link_path}/{target}"))
}

#[cfg(test)]
mod test {
    use super::*;

    /// The expected paths are from JS `unix-path-resolve`.
    #[test]
    fn paths_resolve_from_the_root_as_in_js() {
        for (path, expected) in [
            ("a", "/a"),
            ("/a/", "/a"),
            ("a//b", "/a/b"),
            ("./a/../b", "/b"),
            ("a\\b", "/a/b"),
            ("/a/.", "/a"),
        ] {
            assert_eq!(normalize_file_path(path).unwrap(), expected, "{path:?}");
        }
    }

    /// The expected paths are from JS `unix-path-resolve`.
    #[test]
    fn symlinks_resolve_as_in_js() {
        for (link_path, target, expected) in [
            ("/dir/link", "x", "/dir/link/x"),
            ("/dir/link", "../x", "/dir/x"),
            ("/dir/link", "/x", "/x"),
            ("/dir/link", "./x/../y", "/dir/link/y"),
        ] {
            assert_eq!(resolve_symlink(link_path, target).unwrap(), expected);
        }
        assert!(matches!(
            resolve_symlink("/link", "../../x"),
            Err(Error::PathOutsideDrive(_))
        ));
        assert!(matches!(
            resolve_symlink("/link", ".."),
            Err(Error::RootIsNotAFile)
        ));
    }

    #[test]
    fn the_root_is_a_folder_but_not_a_file() {
        for path in ["", "/", "a/.."] {
            assert_eq!(normalize(path).unwrap(), "", "{path:?}");
            assert!(
                matches!(normalize_file_path(path), Err(Error::RootIsNotAFile)),
                "{path:?}"
            );
        }
    }

    #[test]
    fn paths_cannot_leave_the_drive() {
        for path in ["..", "../x", "a/../../b"] {
            assert!(
                matches!(normalize(path), Err(Error::PathOutsideDrive(_))),
                "{path:?}"
            );
        }
    }
}
