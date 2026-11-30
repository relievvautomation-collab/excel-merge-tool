import json
import os
import threading
import time
import traceback
import uuid
import warnings
from datetime import datetime

from flask import Flask, jsonify, request, send_file, send_from_directory
from flask_cors import CORS
from werkzeug.exceptions import HTTPException, RequestEntityTooLarge

import merge_engine as engine

warnings.filterwarnings('ignore')

app = Flask(__name__, static_folder='.', static_url_path='')
CORS(app, resources={r"/*": {"origins": "*"}})

# ---------- CONFIGURATION ----------
UPLOAD_FOLDER = os.path.join(os.getcwd(), 'uploads')
ALLOWED_EXTENSIONS = set(engine.SUPPORTED_EXTENSIONS)
MAX_FILE_SIZE = 100 * 1024 * 1024  # 100MB per request
FILE_TTL_SECONDS = 3600            # merged files are kept for 1 hour
PREVIEW_ROWS = 100
PREVIEW_ROWS_PER_SHEET = 50

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
app.config['MAX_CONTENT_LENGTH'] = MAX_FILE_SIZE

processed_files = {}
_lock = threading.Lock()

global_stats = {
    "totalSheetsMerged": 0,
    "todaySheetsMerged": 0,
    "lastResetDate": datetime.now().strftime("%Y-%m-%d"),
}


# ---------- ERROR HANDLERS (always JSON) ----------
@app.errorhandler(RequestEntityTooLarge)
def handle_file_too_large(e):
    return jsonify({'error': 'Upload too large. The maximum is 100MB per merge.', 'success': False}), 413


@app.errorhandler(HTTPException)
def handle_http_error(e):
    return jsonify({'error': e.description or e.name, 'success': False}), e.code


@app.errorhandler(Exception)
def handle_unhandled_exception(e):
    traceback.print_exc()
    return jsonify({'error': 'An unexpected error occurred', 'success': False}), 500


# ---------- HELPERS ----------
def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def cleanup_old_files():
    """Delete merged files older than FILE_TTL_SECONDS. Returns count removed."""
    now = time.time()
    removed = 0
    with _lock:
        for sid, info in list(processed_files.items()):
            if now - info['created_ts'] > FILE_TTL_SECONDS:
                try:
                    os.remove(info['path'])
                except OSError:
                    pass
                del processed_files[sid]
                removed += 1
    try:
        for name in os.listdir(UPLOAD_FOLDER):
            path = os.path.join(UPLOAD_FOLDER, name)
            if os.path.isfile(path) and now - os.path.getmtime(path) > FILE_TTL_SECONDS:
                try:
                    os.remove(path)
                except OSError:
                    pass
    except OSError:
        pass
    return removed


def parse_options(form):
    def flag(name, default):
        value = form.get(name)
        if value is None:
            return default
        return str(value).lower() in ('1', 'true', 'yes', 'on')

    column_map = {}
    raw_map = form.get('column_map')
    if raw_map:
        try:
            parsed = json.loads(raw_map)
            if isinstance(parsed, dict):
                column_map = {str(k): str(v) for k, v in parsed.items() if k and v}
        except ValueError:
            pass
    return {
        'add_source_columns': flag('add_source_columns', True),
        'exclude_total_rows': flag('exclude_total_rows', False),
        'column_map': column_map,
    }


def build_preview(result):
    columns = list(result.columns)
    rows = [[engine.display_value(v) for v in row] for row in result.rows[:PREVIEW_ROWS]]
    by_sheet = {}
    counts = {}
    for row, t_idx in zip(result.rows, result.row_source):
        label = result.tables[t_idx].label
        counts[label] = counts.get(label, 0) + 1
        bucket = by_sheet.setdefault(label, [])
        if len(bucket) < PREVIEW_ROWS_PER_SHEET:
            bucket.append([engine.display_value(v) for v in row])
    return {'columns': columns, 'rows': rows, 'by_sheet': by_sheet, 'sheet_row_counts': counts}


def build_sheet_info(result):
    info = {}
    for t_idx, t in enumerate(result.tables):
        rows_out = sum(1 for s in result.row_source if s == t_idx)
        info[t.label] = {
            'filename': t.filename,
            'sheet_name': t.sheet,
            'header_row': (t.header_rows[0] + 1) if t.header_rows else None,
            'row_count': rows_out,
            'column_count': len(t.columns),
        }
    return info


# ---------- ROUTES ----------
@app.route('/')
def index():
    return send_from_directory('.', 'index.html')


@app.route('/merge', methods=['POST'])
def merge_files():
    cleanup_old_files()

    files = [f for f in request.files.getlist('files') if f and f.filename]
    if not files:
        return jsonify({'error': 'No files uploaded', 'success': False}), 400

    for f in files:
        if not allowed_file(f.filename):
            return jsonify({
                'error': f'"{f.filename}" is not a supported file type. Supported: '
                         + ', '.join('.' + e for e in engine.SUPPORTED_EXTENSIONS),
                'success': False,
            }), 400

    options = parse_options(request.form)
    session_id = str(uuid.uuid4())
    saved = []
    try:
        for f in files:
            ext = f.filename.rsplit('.', 1)[1].lower()
            path = os.path.join(UPLOAD_FOLDER, f'{uuid.uuid4().hex}.{ext}')
            f.save(path)
            saved.append((path, os.path.basename(f.filename.replace('\\', '/'))))

        output_path = os.path.join(UPLOAD_FOLDER, f'merged_{session_id}.xlsx')
        try:
            result, file_errors = engine.merge_files(
                saved, output_path,
                add_source_columns=options['add_source_columns'],
                exclude_total_rows=options['exclude_total_rows'],
                column_map=options['column_map'],
            )
        except engine.FileReadError as exc:
            return jsonify({'error': str(exc), 'success': False}), 400
    finally:
        for path, _ in saved:
            try:
                os.remove(path)
            except OSError:
                pass

    if not result.rows:
        message = 'No data found in the uploaded files.'
        if file_errors:
            message += ' ' + ' '.join(f'{e["file"]}: {e["error"]}' for e in file_errors)
        return jsonify({'error': message, 'success': False, 'file_errors': file_errors}), 400

    verification = result.verification
    if verification['file_check'] and not verification['file_check']['passed']:
        # Never offer a file that did not survive the re-read check.
        try:
            os.remove(output_path)
        except OSError:
            pass
        return jsonify({
            'error': 'The merged file failed its final check and was not offered for download: '
                     + verification['file_check']['message'],
            'success': False,
        }), 500

    stats = {
        'tables': len(result.tables),
        'rows': len(result.rows),
        'columns': len(result.columns),
        'files': len(files) - len(file_errors),
        'file_size_kb': round(os.path.getsize(output_path) / 1024, 1),
    }
    with _lock:
        processed_files[session_id] = {
            'path': output_path,
            'created_ts': time.time(),
            'stats': stats,
        }
        today = datetime.now().strftime("%Y-%m-%d")
        if global_stats["lastResetDate"] != today:
            global_stats["todaySheetsMerged"] = 0
            global_stats["lastResetDate"] = today
        global_stats["totalSheetsMerged"] += len(result.tables)
        global_stats["todaySheetsMerged"] += len(result.tables)

    return jsonify({
        'success': True,
        'download_id': session_id,
        'preview': build_preview(result),
        'stats': stats,
        'sheet_info': build_sheet_info(result),
        'verification': verification,
        'warnings': result.warnings,
        'suggestions': result.suggestions,
        'file_errors': file_errors,
        'options': options,
    })


@app.route('/download/<session_id>', methods=['GET'])
def download_file(session_id):
    info = processed_files.get(session_id)
    if not info or not os.path.exists(info['path']):
        return jsonify({'error': 'File not found or expired. Please merge again.', 'success': False}), 404
    return send_file(
        info['path'],
        as_attachment=True,
        download_name=f"Merged_Excel_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )


@app.route('/cleanup', methods=['POST'])
def cleanup():
    return jsonify({'success': True, 'cleaned': cleanup_old_files()})


@app.route('/stats', methods=['GET'])
def get_stats():
    return jsonify(global_stats)


@app.route('/health', methods=['GET'])
def health_check():
    return jsonify({
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'processed_files': len(processed_files),
        'supported_formats': list(engine.SUPPORTED_EXTENSIONS),
    })


cleanup_old_files()

if __name__ == '__main__':
    port = int(os.environ.get("PORT", 10000))
    print(f"Excel Sheet Consolidator running on http://0.0.0.0:{port}")
    app.run(host='0.0.0.0', port=port)
