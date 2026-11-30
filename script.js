// ==========================================================================
// Excel Sheet Consolidator - front end
// ==========================================================================

// Global state
let selectedFiles = [];
let mergeResult = null;      // full JSON response of the last merge
let sessionId = null;
let columnMap = {};          // { "Emp Name": "Employee Name" } chosen by the user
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
const verificationSection = $('verificationSection');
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

    verificationSection.addEventListener('click', (e) => {
        const btn = e.target.closest('[data-combine-from]');
        if (btn) {
            columnMap[btn.getAttribute('data-combine-from')] = btn.getAttribute('data-combine-to');
            mergeFiles();
            return;
        }
        const undo = e.target.closest('[data-uncombine]');
        if (undo) {
            delete columnMap[undo.getAttribute('data-uncombine')];
            mergeFiles();
        }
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
    columnMap = {};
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
                <i class="fas fa-shield-check fa-shield-halved"></i>
                <div>
                    <div class="ready-title">Ready to merge, with an accuracy check</div>
                    <div>• Values copied exactly: leading zeros, dates, blanks and symbols kept</div>
                    <div>• Every row, cell and column total is checked against your files</div>
                    <div>• A "Verification" sheet is added to the merged file as proof</div>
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
    mergeBtn.innerHTML = '<div class="loading"></div> Merging & checking...';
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
        formData.append('column_map', JSON.stringify(columnMap));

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
        renderVerification();
        downloadBtn.disabled = false;

        const seconds = ((mergeEndTime - mergeStartTime) / 1000).toFixed(2);
        if (result.verification.passed) {
            showNotification(`Merged ${fmtInt(result.stats.rows)} rows from ${result.stats.tables} sheet(s) in ${seconds}s. All accuracy checks passed.`, 'success');
        } else {
            showNotification('Merged, but some accuracy checks did not match. Please review the Accuracy Report.', 'error');
        }
        if (result.file_errors && result.file_errors.length) {
            showNotification(`${result.file_errors.length} file(s) could not be read. See the Accuracy Report.`, 'error');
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
// Accuracy report
// --------------------------------------------------------------------------
function renderVerification() {
    const v = mergeResult.verification;
    const passed = v.passed;
    const fileCheck = v.file_check || { passed: false, message: '' };

    const banner = passed
        ? `<div class="verify-banner pass">
               <i class="fas fa-circle-check"></i>
               <div>
                   <div class="verify-title">All accuracy checks passed</div>
                   <div>${fmtInt(v.output_rows)} rows and ${fmtInt(v.cells_checked)} cells were matched against your files. ${escapeHtml(fileCheck.message || '')}</div>
               </div>
           </div>`
        : `<div class="verify-banner fail">
               <i class="fas fa-triangle-exclamation"></i>
               <div>
                   <div class="verify-title">Some checks did not match</div>
                   <div>Please review the rows marked below before using the merged file.</div>
               </div>
           </div>`;

    const stat = (label, value) => `<div class="verify-stat"><div class="verify-stat-value">${value}</div><div class="verify-stat-label">${label}</div></div>`;
    const stats = `<div class="verify-stats">
        ${stat('Rows in your files', fmtInt(v.source_rows))}
        ${stat('Rows left out (see reason)', fmtInt(v.excluded_rows))}
        ${stat('Rows in merged file', fmtInt(v.output_rows))}
        ${stat('Cells checked', fmtInt(v.cells_checked))}
        ${stat('Column totals checked', fmtInt(v.columns.length))}
    </div>`;

    const badge = (ok) => ok
        ? '<span class="badge-ok"><i class="fas fa-check"></i> Match</span>'
        : '<span class="badge-fail"><i class="fas fa-xmark"></i> Mismatch</span>';

    const sourceRows = v.sources.map((s) => {
        const reasons = Object.entries(s.excluded_detail || {}).map(([r, n]) => `${n} ${escapeHtml(r)}`).join(', ');
        return `<tr>
            <td>${escapeHtml(s.file)}</td>
            <td>${escapeHtml(s.sheet)}</td>
            <td>${s.header_row ? 'Row ' + s.header_row + (s.header_rows > 1 ? '-' + (s.header_row + 1) : '') : '-'}</td>
            <td class="num">${fmtInt(s.source_rows)}</td>
            <td class="num" title="${reasons}">${fmtInt(s.excluded_rows)}${reasons ? `<div class="muted">${reasons}</div>` : ''}</td>
            <td class="num">${fmtInt(s.output_rows)}</td>
            <td>${badge(s.ok)}</td>
        </tr>`;
    }).join('');

    const columnRows = v.columns.map((c) => `<tr>
        <td>${escapeHtml(c.column)}</td>
        <td class="num">${fmtNumber(c.source_total)}</td>
        <td class="num">${fmtNumber(c.output_total)}</td>
        <td class="num">${fmtNumber(c.difference)}</td>
        <td>${badge(c.ok)}</td>
    </tr>`).join('');

    let suggestions = '';
    const sugg = mergeResult.suggestions || [];
    const combined = Object.entries(columnMap);
    if (sugg.length || combined.length) {
        suggestions = `<div class="verify-block">
            <h4><i class="fas fa-code-merge"></i> Similar column names</h4>
            <p class="muted">These columns have different names but may hold the same information. They are kept separate unless you choose to combine them.</p>
            ${sugg.map((s) => `<div class="suggestion">
                <span><strong>${escapeHtml(s.from)}</strong> &rarr; <strong>${escapeHtml(s.to)}</strong> <span class="muted">(${escapeHtml(s.reason)})</span></span>
                <button class="btn btn-secondary btn-sm" data-combine-from="${escapeHtml(s.from)}" data-combine-to="${escapeHtml(s.to)}">Combine into "${escapeHtml(s.to)}"</button>
            </div>`).join('')}
            ${combined.map(([from, to]) => `<div class="suggestion combined">
                <span><i class="fas fa-check"></i> <strong>${escapeHtml(from)}</strong> combined into <strong>${escapeHtml(to)}</strong></span>
                <button class="btn btn-secondary btn-sm" data-uncombine="${escapeHtml(from)}">Undo</button>
            </div>`).join('')}
        </div>`;
    }

    const notes = (mergeResult.warnings || []).map((w) => `<li>${escapeHtml(w)}</li>`).join('');
    const errors = (mergeResult.file_errors || []).map((e) => `<li><strong>${escapeHtml(e.file)}:</strong> ${escapeHtml(e.error)}</li>`).join('');

    verificationSection.innerHTML = `
        <div class="section-header">
            <h2><i class="fas fa-shield-halved"></i> Accuracy Report</h2>
        </div>
        <div class="verify-body">
            ${banner}
            ${stats}
            ${errors ? `<div class="verify-block error-block"><h4><i class="fas fa-file-circle-xmark"></i> Files that could not be read (not included)</h4><ul>${errors}</ul></div>` : ''}
            ${suggestions}
            <div class="verify-block">
                <h4><i class="fas fa-table-list"></i> Rows per sheet</h4>
                <div class="verify-table-wrap"><table class="verify-table">
                    <thead><tr><th>File</th><th>Sheet</th><th>Header found at</th><th>Rows in file</th><th>Left out</th><th>Rows merged</th><th>Result</th></tr></thead>
                    <tbody>${sourceRows}</tbody>
                </table></div>
            </div>
            <div class="verify-block">
                <h4><i class="fas fa-calculator"></i> Column totals</h4>
                ${columnRows ? `<div class="verify-table-wrap"><table class="verify-table">
                    <thead><tr><th>Column</th><th>Total in your files</th><th>Total in merged file</th><th>Difference</th><th>Result</th></tr></thead>
                    <tbody>${columnRows}</tbody>
                </table></div>` : '<p class="muted">No columns with numbers were found.</p>'}
            </div>
            ${notes ? `<div class="verify-block warn-block"><h4><i class="fas fa-circle-info"></i> Please note</h4><ul>${notes}</ul></div>` : ''}
            <p class="muted verify-foot">The same report is included as a "Verification" sheet inside the downloaded file.</p>
        </div>`;
    verificationSection.style.display = 'block';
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

    const v = mergeResult.verification;
    const box = $('modalVerification');
    box.className = 'disclaimer-box ' + (v.passed ? 'verify-ok' : 'verify-bad');
    box.innerHTML = v.passed
        ? `<h4><i class="fas fa-circle-check"></i> Accuracy verified</h4>
           <p>${fmtInt(v.output_rows)} rows and ${fmtInt(v.cells_checked)} cells match your files, and all ${v.columns.length} column totals agree. The file also contains a "Verification" sheet with the full report.</p>`
        : `<h4><i class="fas fa-triangle-exclamation"></i> Please review before use</h4>
           <p>Some accuracy checks did not match. The "Verification" sheet in the file shows exactly which ones.</p>`;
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
    verificationSection.style.display = 'none';
    verificationSection.innerHTML = '';
}

function resetTool(silent) {
    selectedFiles = [];
    columnMap = {};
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
