// ==========================================================================
// Excel Sheet Consolidator - front end
// ==========================================================================

// Global state
let selectedFiles = [];
let mergeResult = null;      // full JSON response of the last merge
let sessionId = null;
let userData = { totalSheetsMerged: 0, todaySheetsMerged: 0 };

let mergeStartTime = null;
let mergeEndTime = null;
let actualFileSizeKB = null;

const SUPPORTED_EXTENSIONS = ['xlsx', 'xlsm', 'xltx', 'xltm', 'xlsb', 'xls', 'xml', 'ods', 'csv', 'tsv', 'txt'];
const MAX_UPLOAD_BYTES = 100 * 1024 * 1024;

// DOM elements
const $ = (id) => document.getElementById(id);
const uploadArea = $('uploadArea');
const browseButton = $('browseButton');
const fileInput = $('fileInput');
const fileCountEl = $('fileCount');
const summaryFileCount = $('summaryFileCount');
const summarySheetCount = $('summarySheetCount');
const summaryRowCount = $('summaryRowCount');
const summaryColumnCount = $('summaryColumnCount');
const mergeBtn = $('mergeBtn');
const resetBtn = $('resetBtn');
const downloadBtn = $('downloadBtn');
const progressBar = $('progressBar');
const progressFill = $('progressFill');
const sheetSelect = $('sheetSelect');
const tableHeader = $('tableHeader');
const previewBody = $('previewBody');
const previewInfo = $('previewInfo');
const previewCount = $('previewCount');
const reportModal = $('reportModal');
const closeModal = $('closeModal');
const closeModalBtn = $('closeModalBtn');
const confirmDownload = $('confirmDownload');
const optSourceColumns = $('optSourceColumns');
const optExcludeTotals = $('optExcludeTotals');
const totalSheetsCounter = $('totalSheetsCounter');
const todaySheetsCounter = $('todaySheetsCounter');
const currentDate = $('currentDate');

// API: same origin when the page is served by the Flask app locally,
// otherwise the production API.
const API_BASE_URL = ['localhost', '127.0.0.1'].includes(window.location.hostname)
    ? ''
    : 'https://excel-sheet-consolidator.relievv.in';

// --------------------------------------------------------------------------
// Helpers
// --------------------------------------------------------------------------
function escapeHtml(value) {
    return String(value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function fmtInt(n) {
    return Number(n || 0).toLocaleString('en-IN');
}

function fmtNumber(n) {
    if (typeof n !== 'number' || !isFinite(n)) return escapeHtml(n);
    return n.toLocaleString('en-IN', { maximumFractionDigits: 10 });
}

function fileExtension(name) {
    const idx = name.lastIndexOf('.');
    return idx >= 0 ? name.slice(idx + 1).toLowerCase() : '';
}

function formatSize(kb) {
    return kb >= 1024 ? (kb / 1024).toFixed(2) + ' MB' : kb.toFixed(0) + ' KB';
}

// --------------------------------------------------------------------------
// Init
// --------------------------------------------------------------------------
function init() {
    loadUserData();
    resetTool(true);
    setupEventListeners();
    updateCurrentDate();
}

async function loadUserData() {
    try {
        const res = await fetch(API_BASE_URL + '/stats');
        const data = await res.json();
        userData.totalSheetsMerged = data.totalSheetsMerged || 0;
        userData.todaySheetsMerged = data.todaySheetsMerged || 0;
        updateStatisticsCounters();
    } catch (e) {
        console.log('Stats fetch failed', e);
    }
}

function updateStatisticsCounters() {
    totalSheetsCounter.textContent = userData.totalSheetsMerged.toLocaleString();
    todaySheetsCounter.textContent = userData.todaySheetsMerged.toLocaleString();
}

function updateCurrentDate() {
    currentDate.textContent = new Date().toLocaleDateString('en-IN', {
        day: 'numeric', month: 'long', year: 'numeric', weekday: 'long'
    });
}

function setupEventListeners() {
    browseButton.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        fileInput.click();
    });
    uploadArea.addEventListener('click', (e) => {
        if (e.target.closest('#browseButton')) return;
        fileInput.click();
    });
    uploadArea.addEventListener('dragover', (e) => {
        e.preventDefault();
        uploadArea.classList.add('drag-over');
    });
    uploadArea.addEventListener('dragleave', () => uploadArea.classList.remove('drag-over'));
    uploadArea.addEventListener('drop', (e) => {
        e.preventDefault();
        uploadArea.classList.remove('drag-over');
        if (e.dataTransfer.files.length) handleFiles(e.dataTransfer.files);
    });
    fileInput.addEventListener('change', (e) => {
        if (e.target.files && e.target.files.length > 0) handleFiles(e.target.files);
    });

    sheetSelect.addEventListener('change', function () {
        updatePreview(this.value);
    });

    mergeBtn.addEventListener('click', () => mergeFiles());
    resetBtn.addEventListener('click', () => resetTool(false));
    downloadBtn.addEventListener('click', showDownloadModal);
    closeModal.addEventListener('click', () => reportModal.style.display = 'none');
    closeModalBtn.addEventListener('click', () => reportModal.style.display = 'none');
    confirmDownload.addEventListener('click', downloadMergedFile);

    // Changing an option makes the current result out of date
    [optSourceColumns, optExcludeTotals].forEach((el) => el.addEventListener('change', () => {
        if (mergeResult) {
            markResultStale('Options changed. Click "Merge Files" again to apply them.');
        }
    }));

    document.querySelectorAll('.info-tab').forEach((tab) => {
        tab.addEventListener('click', function () {
            switchTab(this.getAttribute('data-tab'));
        });
    });

}

function switchTab(tabId) {
    document.querySelectorAll('.info-tab').forEach((tab) => tab.classList.remove('active'));
    document.querySelector(`.info-tab[data-tab="${tabId}"]`).classList.add('active');
    document.querySelectorAll('.tab-pane').forEach((pane) => pane.classList.remove('active'));
    $(`${tabId}-tab`).classList.add('active');
}

// --------------------------------------------------------------------------
// File selection
// --------------------------------------------------------------------------
function handleFiles(files) {
    const all = Array.from(files);
    const rejected = all.filter((f) => !SUPPORTED_EXTENSIONS.includes(fileExtension(f.name)));
    selectedFiles = all.filter((f) => SUPPORTED_EXTENSIONS.includes(fileExtension(f.name)));
    fileInput.value = '';

    if (rejected.length) {
        showNotification(
            `Skipped ${rejected.length} unsupported file(s): ${rejected.map((f) => f.name).join(', ')}`,
            'error'
        );
    }
    const totalBytes = selectedFiles.reduce((sum, f) => sum + f.size, 0);
    if (totalBytes > MAX_UPLOAD_BYTES) {
        showNotification('The selected files add up to more than 100MB. Please merge them in smaller groups.', 'error');
    }

    updateFileCount();
    clearResult();
    mergeBtn.disabled = selectedFiles.length === 0;
    sheetSelect.innerHTML = '<option value="all">Consolidated View (All Sheets)</option>';
    previewInfo.textContent = selectedFiles.length + ' file(s) selected. Click "Merge Files" to process.';
    previewCount.textContent = 'Showing 0 rows';
    tableHeader.innerHTML = '';

    const items = selectedFiles.map((file, index) => `
        <div class="file-item">
            <i class="fas fa-file-excel"></i>
            <div class="file-item-text">
                <div class="file-item-name">${escapeHtml(file.name)}</div>
                <div class="file-item-meta">
                    <span>${(file.size / 1024).toFixed(1)} KB</span><span>•</span>
                    <span>${escapeHtml(fileExtension(file.name).toUpperCase())} file</span>
                </div>
            </div>
            <div class="file-item-index">${index + 1}</div>
        </div>`).join('');

    previewBody.innerHTML = `
        <tr><td colspan="100" style="padding: 2rem;">
            <div class="selected-files-head">
                <div class="selected-files-icon"><i class="fas fa-file-excel"></i></div>
                <div>
                    <h3>Selected Files (${selectedFiles.length})</h3>
                    <p>Excel (.xlsx, .xlsm, .xlsb, .xls, .xltx), OpenDocument (.ods), XML and CSV/TSV/TXT</p>
                </div>
            </div>
            <div class="selected-files-list">${items || '<p>No supported files selected.</p>'}</div>
            <div class="ready-box">
                <i class="fas fa-info-circle"></i>
                <div>
                    <div class="ready-title">Ready to merge</div>
                    <div>• All sheets of all files are combined into one tab</div>
                    <div>• Values copied exactly: leading zeros, dates, blanks and symbols kept</div>
                    <div>• Columns with the same name are lined up automatically</div>
                </div>
            </div>
        </td></tr>`;
}

function updateFileCount() {
    fileCountEl.textContent = selectedFiles.length;
    summaryFileCount.textContent = selectedFiles.length;
}

// --------------------------------------------------------------------------
// Merge
// --------------------------------------------------------------------------
async function mergeFiles() {
    if (selectedFiles.length === 0) {
        showNotification('Please select at least one file to merge.', 'error');
        return;
    }
    mergeStartTime = Date.now();
    mergeBtn.innerHTML = '<div class="loading"></div> Merging...';
    mergeBtn.disabled = true;
    downloadBtn.disabled = true;
    progressBar.style.display = 'block';
    progressFill.style.width = '10%';
    previewInfo.textContent = 'Processing ' + selectedFiles.length + ' file(s)...';

    try {
        const formData = new FormData();
        selectedFiles.forEach((file) => formData.append('files', file));
        formData.append('add_source_columns', optSourceColumns.checked ? '1' : '0');
        formData.append('exclude_total_rows', optExcludeTotals.checked ? '1' : '0');

        progressFill.style.width = '30%';
        const response = await fetch(API_BASE_URL + '/merge', { method: 'POST', body: formData });
        progressFill.style.width = '80%';

        let result;
        try {
            result = await response.json();
        } catch (e) {
            throw new Error('The server returned an unexpected response (status ' + response.status + ').');
        }
        if (!response.ok || !result.success) {
            throw new Error(result.error || 'Merge failed');
        }
        progressFill.style.width = '100%';
        mergeEndTime = Date.now();

        mergeResult = result;
        sessionId = result.download_id;
        actualFileSizeKB = null;

        summarySheetCount.textContent = fmtInt(result.stats.tables);
        summaryRowCount.textContent = fmtInt(result.stats.rows);
        summaryColumnCount.textContent = fmtInt(result.stats.columns);

        updateSheetDropdown();
        updatePreview('all');
        downloadBtn.disabled = false;

        const seconds = ((mergeEndTime - mergeStartTime) / 1000).toFixed(2);
        const skipped = result.file_errors || [];
        if (skipped.length) {
            showNotification(`Merged ${fmtInt(result.stats.rows)} rows. Could not read: `
                + skipped.map((e) => `${e.file} (${e.error})`).join('; '), 'error');
        } else {
            showNotification(`Merged ${fmtInt(result.stats.rows)} rows from ${result.stats.tables} sheet(s) in ${seconds}s.`, 'success');
        }
    } catch (error) {
        console.error('Error merging files:', error);
        showNotification('Error: ' + error.message, 'error');
        previewInfo.textContent = 'Error: ' + error.message;
    } finally {
        mergeBtn.innerHTML = '<i class="fas fa-cogs"></i> Merge Files';
        mergeBtn.disabled = selectedFiles.length === 0;
        progressBar.style.display = 'none';
    }
}

function markResultStale(message) {
    downloadBtn.disabled = true;
    sessionId = null;
    showNotification(message, 'info');
}

function updateSheetDropdown() {
    const counts = mergeResult.preview.sheet_row_counts || {};
    let html = '<option value="all">Consolidated View (All Sheets)</option>';
    for (const key of Object.keys(mergeResult.sheet_info || {})) {
        html += `<option value="${escapeHtml(key)}">${escapeHtml(key)} (${fmtInt(counts[key] || 0)} rows)</option>`;
    }
    sheetSelect.innerHTML = html;
}

// --------------------------------------------------------------------------
// Preview table
// --------------------------------------------------------------------------
function updatePreview(view) {
    if (!mergeResult || !mergeResult.preview) return;
    const preview = mergeResult.preview;
    const headers = preview.columns;
    let rows, totalRows, info;

    if (view === 'all' || !preview.by_sheet[view]) {
        rows = preview.rows;
        totalRows = mergeResult.stats.rows;
        info = `Consolidated view of all sheets (${Object.keys(mergeResult.sheet_info).length} sheets)`;
    } else {
        rows = preview.by_sheet[view];
        totalRows = preview.sheet_row_counts[view] || rows.length;
        info = `Sheet: ${view}`;
    }

    const isSource = (h) => h === 'Source_File' || h === 'Source_Sheet';
    tableHeader.innerHTML = headers.map((h) =>
        `<th class="${isSource(h) ? 'col-source' : ''}">${isSource(h) ? '<i class="fas fa-database"></i> ' : ''}${escapeHtml(h)}</th>`
    ).join('');

    const shown = rows.slice(0, 50);
    let html = shown.map((row) => '<tr>' + headers.map((h, i) => {
        const value = row[i];
        let cell;
        if (value === '' || value === null || value === undefined) {
            cell = '<span class="cell-empty">-</span>';
        } else if (typeof value === 'number') {
            cell = `<span class="cell-number">${fmtNumber(value)}</span>`;
        } else {
            cell = escapeHtml(value);
        }
        return `<td class="cell-data${isSource(h) ? ' col-source' : ''}">${cell}</td>`;
    }).join('') + '</tr>').join('');

    if (totalRows > shown.length) {
        html += `<tr><td colspan="${headers.length}" class="preview-more">
            <i class="fas fa-info-circle"></i> Showing the first ${shown.length} rows only. All ${fmtInt(totalRows)} rows are in the downloaded file.
        </td></tr>`;
    }
    previewBody.innerHTML = html;
    previewInfo.textContent = info;
    previewCount.textContent = `Showing ${shown.length} of ${fmtInt(totalRows)} rows`;
}

// --------------------------------------------------------------------------
// Download
// --------------------------------------------------------------------------
function showDownloadModal() {
    if (!mergeResult || !sessionId) {
        showNotification('No data to download. Please merge files first.', 'error');
        return;
    }
    const stats = mergeResult.stats;
    $('modalFileCount').textContent = fmtInt(stats.files);
    $('modalSheetCount').textContent = fmtInt(stats.tables);
    $('modalRowCount').textContent = fmtInt(stats.rows);
    $('modalColumnCount').textContent = fmtInt(stats.columns);
    $('modalTime').textContent = mergeStartTime && mergeEndTime
        ? ((mergeEndTime - mergeStartTime) / 1000).toFixed(2) + 's' : '-';
    const sizeKB = actualFileSizeKB || stats.file_size_kb;
    $('modalFileSize').textContent = sizeKB ? formatSize(Math.max(sizeKB, 1)) : '-';
    reportModal.style.display = 'flex';
}

async function downloadMergedFile() {
    if (!sessionId) {
        showNotification('No merged file available for download.', 'error');
        return;
    }
    try {
        confirmDownload.innerHTML = '<div class="loading"></div> Downloading...';
        confirmDownload.disabled = true;

        const response = await fetch(API_BASE_URL + '/download/' + sessionId);
        if (!response.ok) {
            let message = 'Download failed';
            try { message = (await response.json()).error || message; } catch (e) { /* ignore */ }
            throw new Error(message);
        }
        const blob = await response.blob();
        actualFileSizeKB = blob.size / 1024;

        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = 'Merged_Excel_' + new Date().toISOString().slice(0, 10) + '.xlsx';
        document.body.appendChild(a);
        a.click();
        setTimeout(() => {
            document.body.removeChild(a);
            URL.revokeObjectURL(url);
        }, 100);

        await loadUserData();
        $('modalFileSize').textContent = formatSize(actualFileSizeKB);
        setTimeout(() => {
            reportModal.style.display = 'none';
            showNotification('Merged Excel file (' + formatSize(actualFileSizeKB) + ') downloaded successfully!', 'success');
        }, 500);
    } catch (error) {
        console.error('Error downloading file:', error);
        showNotification('Download error: ' + error.message, 'error');
    } finally {
        confirmDownload.innerHTML = '<i class="fas fa-download"></i> Download Merged File';
        confirmDownload.disabled = false;
    }
}

// --------------------------------------------------------------------------
// Reset
// --------------------------------------------------------------------------
function clearResult() {
    mergeResult = null;
    sessionId = null;
    mergeStartTime = null;
    mergeEndTime = null;
    actualFileSizeKB = null;
    summarySheetCount.textContent = '0';
    summaryRowCount.textContent = '0';
    summaryColumnCount.textContent = '0';
    downloadBtn.disabled = true;
}

function resetTool(silent) {
    selectedFiles = [];
    clearResult();
    updateFileCount();
    mergeBtn.disabled = true;
    progressBar.style.display = 'none';
    sheetSelect.innerHTML = '<option value="all">Consolidated View (All Sheets)</option>';
    tableHeader.innerHTML = '';
    previewBody.innerHTML = `
        <tr><td colspan="100" class="preview-empty">
            <div class="preview-empty-box">
                <i class="fas fa-file-excel"></i>
                <h3>Excel Merge Tool Ready</h3>
                <p>Drag & drop your files or click "Browse Files" to begin merging</p>
            </div>
        </td></tr>`;
    previewInfo.textContent = 'No data loaded. Please upload files to begin.';
    previewCount.textContent = 'Showing 0 rows';
    fileInput.value = '';
    if (!silent) showNotification('Tool has been reset successfully.', 'success');
}

// --------------------------------------------------------------------------
// Notifications
// --------------------------------------------------------------------------
function showNotification(message, type = 'info') {
    document.querySelectorAll('.notification').forEach((n) => n.remove());
    const notification = document.createElement('div');
    notification.className = 'notification notification-' + type;
    const icon = type === 'success' ? 'check-circle' : type === 'error' ? 'exclamation-circle' : 'info-circle';
    notification.innerHTML = `<i class="fas fa-${icon}"></i><span>${escapeHtml(message)}</span>`;
    document.body.appendChild(notification);
    setTimeout(() => {
        notification.classList.add('notification-out');
        setTimeout(() => notification.remove(), 300);
    }, 6000);
}

init();
