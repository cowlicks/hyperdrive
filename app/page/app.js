// Names in a drive are anyone's: they are only ever set as text, never as HTML.
const keyInput = document.getElementById('key')
const path = document.getElementById('path')
const status = document.getElementById('status')
const items = document.getElementById('items')

let drive = null

document.getElementById('open').addEventListener('submit', (event) => {
  event.preventDefault()
  drive = keyInput.value.trim()
  show([])
})

// `folders` is the path from the root, as a list of names.
async function show (folders) {
  showPath(folders)
  items.replaceChildren()
  status.textContent = 'Looking for the drive…'
  const folderPath = folders.map(encodeURIComponent).join('/')
  let response
  try {
    response = await fetch(`/drives/${encodeURIComponent(drive)}/entries/${folderPath}`)
  } catch (error) {
    status.textContent = `Could not ask for the folder: ${error}`
    return
  }
  if (!response.ok) {
    status.textContent = await response.text()
    return
  }
  const listed = await response.json()
  status.textContent = listed.length === 0 ? 'This folder is empty.' : ''
  for (const item of listed) items.append(itemRow(item, folders))
}

function itemRow (item, folders) {
  const row = document.createElement('li')
  row.className = item.kind
  const icon = { folder: '📁', file: '📄', symlink: '🔗' }[item.kind]
  const name = document.createElement('span')
  name.className = 'name'
  name.textContent = `${icon} ${item.name}`
  const size = document.createElement('span')
  size.className = 'size'
  size.textContent = item.size === null ? '' : readableBytes(item.size)
  row.append(name, size)
  if (item.kind === 'folder') row.addEventListener('click', () => show([...folders, item.name]))
  return row
}

function showPath (folders) {
  const parts = [['/', []], ...folders.map((name, index) => [name, folders.slice(0, index + 1)])]
  path.replaceChildren(...parts.flatMap(([name, to], index) => {
    const link = document.createElement('button')
    link.textContent = name
    link.addEventListener('click', () => show(to))
    return index === 0 ? [link] : [' / ', link]
  }))
}

function readableBytes (bytes) {
  const units = ['B', 'kB', 'MB', 'GB', 'TB']
  let unit = 0
  while (bytes >= 1000 && unit < units.length - 1) { bytes /= 1000; unit++ }
  return `${unit === 0 ? bytes : bytes.toFixed(1)} ${units[unit]}`
}
