// ── Tauri API ───────────────────────────────────────────────────────
const invoke = window.__TAURI__ && window.__TAURI__.core
  ? window.__TAURI__.core.invoke
  : null;
const tauriListen = window.__TAURI__ && window.__TAURI__.event
  ? window.__TAURI__.event.listen
  : null;

function getDialogApi() {
  if (window.__TAURI__ && window.__TAURI__.dialog) return window.__TAURI__.dialog;
  if (window.__TAURI_PLUGIN_DIALOG__) return window.__TAURI_PLUGIN_DIALOG__;
  return null;
}

function getTauriWindow() {
  if (window.__TAURI__ && window.__TAURI__.window) return window.__TAURI__.window;
  return null;
}

let connected = false;
let currentPath = ".";
let mounted = false;
let mountedLetter = "";
let currentView = "list"; // "list" or "grid"

// ── SVG Icon Templates ──────────────────────────────────────────────

var SVG = {
  // Action icons
  download: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>',
  rename: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M11 4H4a2 2 0 00-2 2v14a2 2 0 002 2h14a2 2 0 002-2v-7"/><path d="M18.5 2.5a2.121 2.121 0 013 3L12 15l-4 1 1-4 9.5-9.5z"/></svg>',
  delete: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="3 6 5 6 21 6"/><path d="M19 6v14a2 2 0 01-2 2H7a2 2 0 01-2-2V6m3 0V4a2 2 0 012-2h4a2 2 0 012 2v2"/></svg>',
  // Empty state icons
  emptyFolder: '<div class="empty-icon-wrap"><svg class="empty-icon" viewBox="0 0 24 24" width="32" height="32" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M22 19a2 2 0 01-2 2H4a2 2 0 01-2-2V5a2 2 0 012-2h5l2 3h9a2 2 0 012 2z"/></svg></div>',
  serverIcon: '<div class="empty-icon-wrap"><svg class="empty-icon" viewBox="0 0 24 24" width="32" height="32" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="2" width="20" height="8" rx="2" ry="2"/><rect x="2" y="14" width="20" height="8" rx="2" ry="2"/><line x1="6" y1="6" x2="6.01" y2="6"/><line x1="6" y1="18" x2="6.01" y2="18"/></svg></div>'
};

// ── File Type Icons (per-type SVG + CSS class) ──────────────────────

var FILE_ICONS = {
  folder:  '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 19a2 2 0 01-2 2H4a2 2 0 01-2-2V5a2 2 0 012-2h5l2 3h9a2 2 0 012 2z"/></svg>',
  file:    '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M13 2H6a2 2 0 00-2 2v16a2 2 0 002 2h12a2 2 0 002-2V9z"/><polyline points="13 2 13 9 20 9"/></svg>',
  image:   '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="18" height="18" rx="2" ry="2"/><circle cx="8.5" cy="8.5" r="1.5"/><polyline points="21 15 16 10 5 21"/></svg>',
  video:   '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="2" width="20" height="20" rx="2.18" ry="2.18"/><path d="M10 8l6 4-6 4V8z"/></svg>',
  audio:   '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/></svg>',
  pdf:     '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 00-2 2v16a2 2 0 002 2h12a2 2 0 002-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/><polyline points="10 9 9 9 8 9"/></svg>',
  doc:     '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 00-2 2v16a2 2 0 002 2h12a2 2 0 002-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/><polyline points="10 9 9 9 8 9"/></svg>',
  sheet:   '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 00-2 2v16a2 2 0 002 2h12a2 2 0 002-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="8" y1="13" x2="16" y2="13"/><line x1="8" y1="17" x2="16" y2="17"/><line x1="12" y1="9" x2="12" y2="21"/></svg>',
  slide:   '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="3" width="20" height="14" rx="2" ry="2"/><line x1="8" y1="21" x2="16" y2="21"/><line x1="12" y1="17" x2="12" y2="21"/></svg>',
  archive: '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="21 8 21 21 3 21 3 8"/><rect x="1" y="3" width="22" height="5"/><line x1="10" y1="12" x2="14" y2="12"/></svg>',
  code:    '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="16 18 22 12 16 6"/><polyline points="8 6 2 12 8 18"/></svg>',
  exe:     '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="4 17 10 11 4 5"/><line x1="12" y1="19" x2="20" y2="19"/></svg>',
  text:    '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 00-2 2v16a2 2 0 002 2h12a2 2 0 002-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/></svg>',
  font:    '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="4 7 4 4 20 4 20 7"/><line x1="9" y1="20" x2="15" y2="20"/><line x1="12" y1="4" x2="12" y2="20"/></svg>'
};

// Extension → file type mapping
var EXT_TYPE_MAP = {
  // Images
  jpg: "image", jpeg: "image", png: "image", gif: "image", bmp: "image",
  webp: "image", svg: "image", ico: "image", tiff: "image", tif: "image",
  avif: "image", heic: "image", heif: "image", raw: "image", psd: "image",
  // Video
  mp4: "video", avi: "video", mkv: "video", mov: "video", wmv: "video",
  flv: "video", webm: "video", m4v: "video", mpg: "video", mpeg: "video",
  "3gp": "video", ts: "video",
  // Audio
  mp3: "audio", wav: "audio", flac: "audio", aac: "audio", ogg: "audio",
  wma: "audio", m4a: "audio", opus: "audio", aiff: "audio", mid: "audio",
  midi: "audio",
  // PDF
  pdf: "pdf",
  // Documents
  doc: "doc", docx: "doc", rtf: "doc", odt: "doc", pages: "doc",
  // Spreadsheets
  xls: "sheet", xlsx: "sheet", csv: "sheet", ods: "sheet", numbers: "sheet",
  // Presentations
  ppt: "slide", pptx: "slide", odp: "slide", key: "slide",
  // Archives
  zip: "archive", rar: "archive", "7z": "archive", tar: "archive",
  gz: "archive", bz2: "archive", xz: "archive", zst: "archive",
  // Code
  js: "code", jsx: "code", mjs: "code",
  py: "code", rs: "code", go: "code", java: "code",
  c: "code", cpp: "code", h: "code", hpp: "code",
  html: "code", htm: "code", css: "code", scss: "code", less: "code",
  json: "code", xml: "code", yaml: "code", yml: "code", toml: "code",
  sh: "code", bash: "code", ps1: "code", rb: "code", php: "code",
  swift: "code", kt: "code", scala: "code", lua: "code", r: "code",
  sql: "code", graphql: "code", proto: "code", vue: "code", svelte: "code",
  // Plain text
  txt: "text", md: "text", markdown: "text", log: "text", ini: "text",
  cfg: "text", conf: "text", env: "text",
  // Executables
  exe: "exe", msi: "exe", bat: "exe", cmd: "exe", com: "exe",
  app: "exe", dmg: "exe", deb: "exe", rpm: "exe", appimage: "exe",
  // Fonts
  ttf: "font", otf: "font", woff: "font", woff2: "font", eot: "font"
};

function getFileType(name) {
  var dot = name.lastIndexOf(".");
  if (dot < 0) return "file";
  var ext = name.substring(dot + 1).toLowerCase();
  return EXT_TYPE_MAP[ext] || "file";
}

function getFileIconSvg(name) {
  var type = getFileType(name);
  return FILE_ICONS[type] || FILE_ICONS.file;
}

function getFileIconClass(name) {
  return "ftype-" + getFileType(name);
}

// ── Helpers ─────────────────────────────────────────────────────────

function setStatus(msg) {
  document.getElementById("status-message").textContent = msg;
}

function formatSize(bytes) {
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.floor(Math.log(bytes) / Math.log(1024));
  return (bytes / Math.pow(1024, i)).toFixed(i > 0 ? 1 : 0) + " " + units[i];
}

function formatDate(ts) {
  const d = new Date(ts * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return d.getFullYear() + "-" + pad(d.getMonth()+1) + "-" + pad(d.getDate())
    + " " + pad(d.getHours()) + ":" + pad(d.getMinutes());
}

function showProgress(label, pct) {
  var c = document.getElementById("progress-container");
  c.classList.remove("hidden");
  document.getElementById("progress-fill").style.width = pct + "%";
  document.getElementById("progress-text").textContent = label + "  " + pct + "%";
}

function hideProgress() {
  document.getElementById("progress-container").classList.add("hidden");
}

// ── Connection ──────────────────────────────────────────────────────

async function doConnect() {
  if (!invoke) { setStatus("Error: Tauri invoke API not available"); return; }
  var addr = document.getElementById("server-addr").value.trim();
  if (!addr) { setStatus("Please enter server address"); return; }

  setStatus("Connecting to " + addr + "...");
  try {
    var msg = await invoke("connect", { addr: addr });
    connected = true;
    updateConnectionUI();
    setStatus(msg);
    currentPath = ".";
    await refreshDir();
  } catch (e) {
    setStatus("Connection failed: " + String(e));
  }
}

async function doDisconnect() {
  try { if (invoke) await invoke("disconnect"); } catch(_) {}
  connected = false;
  currentPath = ".";
  updateConnectionUI();
  clearFileList();
  setStatus("Disconnected");
}

function updateConnectionUI() {
  var btn = document.getElementById("btn-connect");
  var ind = document.getElementById("status-indicator");
  var mountBtn = document.getElementById("btn-mount");
  if (connected) {
    btn.querySelector("span").textContent = "Disconnect";
    btn.classList.add("connected");
    ind.className = "status-dot connected";
    ind.title = "Connected";
    mountBtn.disabled = false;
  } else {
    btn.querySelector("span").textContent = "Connect";
    btn.classList.remove("connected");
    ind.className = "status-dot disconnected";
    ind.title = "Disconnected";
    mountBtn.disabled = true;
    mounted = false;
    mountedLetter = "";
    updateMountButtonUI();
  }
}

function updateMountButtonUI() {
  var mountBtn = document.getElementById("btn-mount");
  if (mounted) {
    mountBtn.title = "Unmount " + mountedLetter + ":";
    mountBtn.classList.add("mounted");
  } else {
    mountBtn.title = "Mount as Windows drive";
    mountBtn.classList.remove("mounted");
  }
}

// ── Directory ───────────────────────────────────────────────────────

async function navigateTo(path) {
  if (!connected) return;
  currentPath = path;
  await refreshDir();
}

async function refreshDir() {
  if (!connected || !invoke) return;
  setStatus("Loading...");
  try {
    var entries = await invoke("list_dir", { path: currentPath });
    renderFileList(entries);
    updateBreadcrumb();
    setStatus(entries.length + " items");
  } catch (e) {
    setStatus("Error: " + String(e));
    if (String(e).indexOf("Not connected") >= 0) {
      connected = false;
      updateConnectionUI();
    }
  }
}

function updateBreadcrumb() {
  var bc = document.getElementById("breadcrumb");
  bc.innerHTML = "";

  var root = document.createElement("span");
  root.className = "crumb";
  root.innerHTML = '<svg class="crumb-home-icon" viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 9l9-7 9 7v11a2 2 0 01-2 2H5a2 2 0 01-2-2z"/><polyline points="9 22 9 12 15 12 15 22"/></svg> Root';
  root.addEventListener("click", function() { navigateTo("."); });
  bc.appendChild(root);

  if (currentPath && currentPath !== ".") {
    var parts = currentPath.split("/").filter(Boolean);
    var acc = "";
    for (var i = 0; i < parts.length; i++) {
      var sep = document.createElement("span");
      sep.className = "crumb-separator";
      sep.textContent = "\u203A"; // › character
      bc.appendChild(sep);

      acc += (acc ? "/" : "") + parts[i];
      var crumb = document.createElement("span");
      crumb.className = "crumb";
      crumb.textContent = parts[i];
      (function(p) {
        crumb.addEventListener("click", function() { navigateTo(p); });
      })(acc);
      bc.appendChild(crumb);
    }
  }
}

// ── File List ───────────────────────────────────────────────────────

function renderFileList(entries) {
  var container = document.getElementById("file-tbody");
  container.innerHTML = "";

  if (entries.length === 0) {
    container.innerHTML =
      '<div class="empty-state">' +
        SVG.emptyFolder +
        '<p class="empty-title">No files yet</p>' +
        '<p class="empty-subtitle">Drop files here or click Upload to add files</p>' +
      '</div>';
    return;
  }

  for (var i = 0; i < entries.length; i++) {
    var entry = entries[i];
    var row = document.createElement("div");
    row.className = "file-row";

    // Double-click: open file or navigate into directory
    (function(name, isDir) {
      row.addEventListener("dblclick", function(e) {
        e.preventDefault();
        if (isDir) {
          var dirPath = currentPath === "." ? name : currentPath + "/" + name;
          navigateTo(dirPath);
        } else {
          openFile(name);
        }
      });
    })(entry.name, entry.is_dir);

    // Name column
    var colName = document.createElement("div");
    colName.className = "col-name";

    var iconWrap = document.createElement("div");
    if (entry.is_dir) {
      iconWrap.className = "file-icon-wrap folder";
      iconWrap.innerHTML = FILE_ICONS.folder;
    } else {
      iconWrap.className = "file-icon-wrap " + getFileIconClass(entry.name);
      iconWrap.innerHTML = getFileIconSvg(entry.name);
    }
    colName.appendChild(iconWrap);

    var nameSpan = document.createElement("span");
    nameSpan.className = "entry-name" + (entry.is_dir ? " dir-link" : "");
    nameSpan.textContent = entry.name;
    if (entry.is_dir) {
      (function(name) {
        var dirPath = currentPath === "." ? name : currentPath + "/" + name;
        nameSpan.addEventListener("click", function() { navigateTo(dirPath); });
      })(entry.name);
    }
    colName.appendChild(nameSpan);
    row.appendChild(colName);

    // Size column
    var colSize = document.createElement("span");
    colSize.className = "col-size";
    colSize.textContent = entry.is_dir ? "--" : formatSize(entry.size);
    row.appendChild(colSize);

    // Modified column
    var colMod = document.createElement("span");
    colMod.className = "col-modified";
    colMod.textContent = entry.modified > 0 ? formatDate(entry.modified) : "--";
    row.appendChild(colMod);

    // Actions column
    var colAct = document.createElement("div");
    colAct.className = "row-actions";

    if (!entry.is_dir) {
      (function(name) {
        var dlBtn = document.createElement("button");
        dlBtn.className = "action-btn";
        dlBtn.title = "Download";
        dlBtn.innerHTML = SVG.download;
        dlBtn.addEventListener("click", function() { downloadEntry(name); });
        colAct.appendChild(dlBtn);
      })(entry.name);
    }

    (function(name, span) {
      var renBtn = document.createElement("button");
      renBtn.className = "action-btn";
      renBtn.title = "Rename";
      renBtn.innerHTML = SVG.rename;
      renBtn.addEventListener("click", function() { renameEntry(name, span); });
      colAct.appendChild(renBtn);
    })(entry.name, nameSpan);

    (function(name, isDir) {
      var delBtn = document.createElement("button");
      delBtn.className = "action-btn delete";
      delBtn.title = "Delete";
      delBtn.innerHTML = SVG.delete;
      delBtn.addEventListener("click", function() { deleteEntry(name, isDir); });
      colAct.appendChild(delBtn);
    })(entry.name, entry.is_dir);

    row.appendChild(colAct);
    container.appendChild(row);
  }
}

function clearFileList() {
  document.getElementById("file-tbody").innerHTML =
    '<div class="empty-state">' +
      SVG.serverIcon +
      '<p class="empty-title">Connect to a server</p>' +
      '<p class="empty-subtitle">Enter your server address above and click Connect to get started</p>' +
    '</div>';
  updateBreadcrumb();
}

// ── Actions ─────────────────────────────────────────────────────────

async function uploadFiles() {
  if (!connected || !invoke) return;
  try {
    var paths = null;
    var dlg = getDialogApi();
    if (dlg && dlg.open) {
      var selected = await dlg.open({ multiple: true, title: "Select files to upload" });
      if (!selected) return;
      paths = Array.isArray(selected) ? selected : [selected];
    } else {
      var localDir = prompt("Enter full paths of files to upload (comma separated):");
      if (!localDir) return;
      paths = localDir.split(",").map(function(s) { return s.trim(); }).filter(Boolean);
    }
    if (!paths || paths.length === 0) return;

    showProgress("Uploading...", 0);
    setStatus("Uploading " + paths.length + " file(s)...");
    var msg = await invoke("upload_files", { localPaths: paths, remoteDir: currentPath });
    hideProgress();
    setStatus(msg);
    await refreshDir();
  } catch (e) {
    hideProgress();
    setStatus("Upload failed: " + String(e));
  }
}

async function downloadEntry(name) {
  if (!connected || !invoke) return;
  try {
    var localDir = null;
    var dlg = getDialogApi();
    if (dlg && dlg.save) {
      var savePath = await dlg.save({ title: "Save file as", defaultPath: name });
      if (!savePath) return;
      var lastSep = Math.max(savePath.lastIndexOf("/"), savePath.lastIndexOf("\\"));
      localDir = lastSep >= 0 ? savePath.substring(0, lastSep) : ".";
    } else {
      localDir = prompt("Enter local directory to save to:", "C:\\Downloads");
      if (!localDir) return;
    }
    var remotePath = currentPath === "." ? name : currentPath + "/" + name;
    setStatus("Downloading " + name + "...");
    var msg = await invoke("download_file", { remotePath: remotePath, localDir: localDir });
    setStatus(msg);
  } catch (e) {
    setStatus("Download failed: " + String(e));
  }
}

async function deleteEntry(name, isDir) {
  if (!connected || !invoke) return;
  var type_ = isDir ? "directory" : "file";
  if (!confirm('Delete ' + type_ + ' "' + name + '"?')) return;
  var remotePath = currentPath === "." ? name : currentPath + "/" + name;
  try {
    setStatus("Deleting " + name + "...");
    await invoke("delete_item", { path: remotePath });
    setStatus("Deleted " + name);
    await refreshDir();
  } catch (e) {
    setStatus("Delete failed: " + String(e));
  }
}

async function renameEntry(oldName, nameSpan) {
  if (!connected || !invoke) return;
  var input = document.createElement("input");
  input.type = "text";
  input.className = "rename-input";
  input.value = oldName;
  var originalText = nameSpan.textContent;
  nameSpan.textContent = "";
  nameSpan.appendChild(input);
  input.focus();
  input.select();

  var done = false;
  function finish() {
    if (done) return;
    done = true;
    var newName = input.value.trim();
    if (!newName || newName === oldName) {
      nameSpan.textContent = originalText;
      return;
    }
    var oldPath = currentPath === "." ? oldName : currentPath + "/" + oldName;
    var newPath = currentPath === "." ? newName : currentPath + "/" + newName;
    invoke("rename_item", { oldPath: oldPath, newPath: newPath }).then(function() {
      setStatus("Renamed " + oldName + " to " + newName);
      refreshDir();
    }).catch(function(e) {
      nameSpan.textContent = originalText;
      setStatus("Rename failed: " + String(e));
    });
  }
  input.addEventListener("keydown", function(e) {
    if (e.key === "Enter") { e.preventDefault(); finish(); }
    else if (e.key === "Escape") { done = true; nameSpan.textContent = originalText; }
  });
  input.addEventListener("blur", finish);
}

async function createFolder() {
  if (!connected || !invoke) return;
  var name = prompt("Enter folder name:");
  if (!name || !name.trim()) return;
  var remotePath = currentPath === "." ? name.trim() : currentPath + "/" + name.trim();
  try {
    setStatus("Creating folder...");
    await invoke("create_dir", { path: remotePath });
    setStatus("Created folder: " + name.trim());
    await refreshDir();
  } catch (e) {
    setStatus("Create folder failed: " + String(e));
  }
}

// ── Open File (double-click) ─────────────────────────────────────────

async function openFile(name) {
  if (!connected || !invoke) return;

  if (mounted && mountedLetter) {
    // Drive is mounted — open directly via the mount path (like Explorer)
    var winPath = mountedLetter + ":\\";
    if (currentPath && currentPath !== ".") {
      winPath += currentPath.replace(/\//g, "\\") + "\\";
    }
    winPath += name;
    try {
      await invoke("open_file_native", { path: winPath });
      setStatus("Opened " + name);
    } catch (e) {
      setStatus("Open failed: " + String(e));
    }
  } else {
    // No mount — download to temp, then open
    var remotePath = currentPath === "." ? name : currentPath + "/" + name;
    showProgress("Downloading " + name, 0);
    setStatus("Downloading " + name + "...");
    try {
      var msg = await invoke("download_and_open", { remotePath: remotePath, fileName: name });
      hideProgress();
      setStatus(msg);
    } catch (e) {
      hideProgress();
      setStatus("Open failed: " + String(e));
    }
  }
}

// ── Mount Drive ─────────────────────────────────────────────────────

async function doMountDrive() {
  if (!connected || !invoke) return;
  if (mounted) {
    await doUnmountDrive();
    return;
  }
  var letter = prompt("Enter drive letter to mount (A-Z):", "Z");
  if (!letter || !letter.trim()) return;
  letter = letter.trim().charAt(0).toUpperCase();
  if (letter < "A" || letter > "Z") {
    setStatus("Invalid drive letter: " + letter);
    return;
  }

  setStatus("Mounting " + letter + ":\\ ...");
  try {
    var msg = await invoke("mount_webdav", { driveLetter: letter });
    mounted = true;
    mountedLetter = letter;
    updateMountButtonUI();
    setStatus(msg);
  } catch (e) {
    setStatus("Mount failed: " + String(e));
  }
}

async function doUnmountDrive() {
  if (!invoke || !mounted) return;
  setStatus("Unmounting " + mountedLetter + ":\\ ...");
  try {
    var msg = await invoke("unmount_webdav", { driveLetter: mountedLetter });
    mounted = false;
    mountedLetter = "";
    updateMountButtonUI();
    setStatus(msg);
  } catch (e) {
    setStatus("Unmount failed: " + String(e));
  }
}

// ── View Toggle ─────────────────────────────────────────────────────

function setView(view) {
  currentView = view;
  var container = document.getElementById("file-list-container");
  var btnList = document.getElementById("btn-view-list");
  var btnGrid = document.getElementById("btn-view-grid");

  if (view === "grid") {
    container.classList.add("grid-view");
    btnGrid.classList.add("active");
    btnList.classList.remove("active");
  } else {
    container.classList.remove("grid-view");
    btnList.classList.add("active");
    btnGrid.classList.remove("active");
  }
}

// ── Drag & Drop ─────────────────────────────────────────────────────

async function setupDragDrop() {
  if (!invoke) return;
  var overlay = document.getElementById("drop-overlay");
  try {
    var winApi = getTauriWindow();
    if (!winApi || !winApi.getCurrentWindow) return;
    var cw = winApi.getCurrentWindow();
    if (!cw || !cw.onDragDropEvent) return;
    await cw.onDragDropEvent(async function(event) {
      if (event.payload.type === "over") {
        overlay.classList.add("active");
      } else if (event.payload.type === "drop") {
        overlay.classList.remove("active");
        if (!connected) { setStatus("Connect first"); return; }
        var paths = event.payload.paths;
        if (paths && paths.length > 0) {
          showProgress("Uploading...", 0);
          setStatus("Uploading " + paths.length + " file(s)...");
          try {
            var msg = await invoke("upload_files", { localPaths: paths, remoteDir: currentPath });
            hideProgress();
            setStatus(msg);
            await refreshDir();
          } catch (e) {
            hideProgress();
            setStatus("Upload failed: " + String(e));
          }
        }
      } else if (event.payload.type === "cancel") {
        overlay.classList.remove("active");
      }
    });
  } catch (e) { /* drag-drop not available */ }
}

// ── Progress Events ─────────────────────────────────────────────────

async function setupProgressListener() {
  if (!tauriListen) return;
  try {
    await tauriListen("transfer-progress", function(event) {
      var p = event.payload;
      if (p.total_bytes > 0) {
        showProgress(p.file_name, Math.round((p.bytes_sent / p.total_bytes) * 100));
      }
    });
  } catch (e) { /* listener not available */ }
}

// ── File Change Listener (server-push auto-refresh) ─────────────────

var _fileChangeTimer = null;

async function setupFileChangeListener() {
  if (!tauriListen) return;
  try {
    await tauriListen("file-changed", function() {
      if (!connected) return;
      // Debounce: wait 500ms of silence before refreshing
      if (_fileChangeTimer) clearTimeout(_fileChangeTimer);
      _fileChangeTimer = setTimeout(function() {
        _fileChangeTimer = null;
        refreshDir();
        // Also notify Windows Explorer to refresh the mounted drive
        if (mounted && mountedLetter && invoke) {
          invoke("refresh_explorer", { driveLetter: mountedLetter }).catch(function() {});
        }
      }, 500);
    });
  } catch (e) { /* listener not available */ }
}

// ── Wire up all event listeners ─────────────────────────────────────

document.getElementById("btn-connect").addEventListener("click", function() {
  if (connected) { doDisconnect(); } else { doConnect(); }
});

document.getElementById("btn-upload").addEventListener("click", function() {
  uploadFiles();
});

document.getElementById("btn-newfolder").addEventListener("click", function() {
  createFolder();
});

document.getElementById("btn-refresh").addEventListener("click", function() {
  refreshDir();
});

document.getElementById("btn-mount").addEventListener("click", function() {
  doMountDrive();
});

document.getElementById("server-addr").addEventListener("keydown", function(e) {
  if (e.key === "Enter") {
    if (connected) { doDisconnect(); } else { doConnect(); }
  }
});

document.getElementById("btn-view-list").addEventListener("click", function() {
  setView("list");
});

document.getElementById("btn-view-grid").addEventListener("click", function() {
  setView("grid");
});

// ── Init ────────────────────────────────────────────────────────────

setStatus("Ready (invoke=" + (invoke ? "OK" : "MISSING") + ")");
setupDragDrop();
setupProgressListener();
setupFileChangeListener();
