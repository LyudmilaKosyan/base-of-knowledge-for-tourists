import glob
import logging
import os
import sys
import time
from datetime import datetime

import httpx
import openai

logging.basicConfig(stream=sys.stdout,
                    level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s')

api_key = os.environ.get('OPENAI_KEY')
project_id = os.environ.get('PROJECT_ID')
org_id = 'org-IjDd7E23S28oTqtIAVdh9D7X'
upload_path = os.environ.get('UPLOAD_PATH')
vector_store_prefix = os.environ.get('VECTOR_STORE_NAME_PREFIX', 'AiDatabase')

# project_id = 'proj_FnFto9C9WNxa7tE6wri4rGR7'

# Init check
if all((api_key, project_id)):
    proxy = "socks5://proxy.travelata.lan:1080"
    client = openai.OpenAI(http_client=httpx.Client(proxy=proxy),
                           api_key=api_key,
                           project=project_id,
                           organization=org_id)
    # Если передан glob-паттерн, используем glob с рекурсией
    # Но если паттерн заканчивается на '/*', то используем os.walk для рекурсивного обхода всех подпапок
    if upload_path.endswith('/*'):
        base_dir = upload_path[:-2]
        file_paths = []
        for root, dirs, files in os.walk(base_dir):
            for file in files:
                file_paths.append(os.path.join(root, file))
    else:
        file_paths = glob.glob(upload_path, recursive=True)
    # Фильтруем только файлы (исключаем директории)
    file_paths = [f for f in file_paths if os.path.isfile(f) and not os.path.isdir(f)]
    if len(file_paths) == 0:
        logging.error('No files found to upload.')
        sys.exit(1)
    # Логируем количество найденных файлов и отфильтрованных директорий
    logging.info(f'Found {len(file_paths)} files to upload.')
    retry_per_operation_count = 10
    batch_process_interval = 1
else:
    logging.error('Init failed: OPENAI_KEY or PROJECT_ID is not set.')
    sys.exit(1)


def upload_and_attach_files(vs_id):
    """Upload and attach files to vector store using batch API (up to 500 files per batch)."""
    batch_size = 500
    file_batches = [file_paths[i:i+batch_size] for i in range(0, len(file_paths), batch_size)]

    total_uploaded = 0
    retrys = retry_per_operation_count

    for batch_num, batch_paths in enumerate(file_batches, 1):
        # Фильтруем только файлы (дополнительная защита от директорий)
        file_paths_in_batch = [path for path in batch_paths if os.path.isfile(path) and not os.path.isdir(path)]
        if len(file_paths_in_batch) != len(batch_paths):
            skipped = len(batch_paths) - len(file_paths_in_batch)
            logging.warning(f'Batch {batch_num}: skipped {skipped} non-file paths (directories or special files)')

        logging.info(f'Processing batch {batch_num}/{len(file_batches)} ({len(file_paths_in_batch)} files)')

        attempts = 0
        while attempts <= retrys:
            file_streams = [open(path, 'rb') for path in file_paths_in_batch]

            try:
                # Upload and attach all files in one API call
                file_batch = client.vector_stores.file_batches.upload_and_poll(
                    vector_store_id=vs_id,
                    files=file_streams
                )

                # Log detailed statistics
                counts = file_batch.file_counts
                logging.info(f'Batch {batch_num} status: {file_batch.status}')
                logging.info(f'  Total: {counts.total}, Completed: {counts.completed}, '
                             f'Failed: {counts.failed}, In Progress: {counts.in_progress}, '
                             f'Cancelled: {counts.cancelled}')

                # Check result - MUST have ALL files completed successfully
                if file_batch.status == 'completed' and counts.failed == 0 and counts.completed == len(batch_paths):
                    total_uploaded += counts.completed
                    logging.info(f'Batch {batch_num} SUCCESS: all {counts.completed} files uploaded')
                    break
                else:
                    # Any failure means retry or fail
                    if counts.failed > 0:
                        logging.error(f'Batch {batch_num} FAILED: {counts.failed} files failed')
                    else:
                        logging.warning(f'Batch {batch_num} incomplete status: {file_batch.status}')

                    if attempts == retrys:
                        logging.error(f'Batch {batch_num} failed after {retrys+1} attempts')
                        return 0  # Signal complete failure
                    attempts += 1
                    time.sleep(5)

            except Exception as e:
                logging.error(f'Batch {batch_num} error: {e}')
                if attempts == retrys:
                    logging.error(f'Batch {batch_num} failed after {retrys+1} attempts')
                    return 0  # Signal complete failure
                attempts += 1
                time.sleep(5)

            finally:
                # Always close file streams
                for f in file_streams:
                    f.close()

        time.sleep(batch_process_interval)

    return total_uploaded


def _create_vs():
    vs_name = f'tmp_{vector_store_prefix}' + datetime.now().strftime('%Y-%m-%d-%H-%M')
    retrys = retry_per_operation_count
    while True:
        try:
            result = client.vector_stores.create(name=vs_name, timeout=3)
        except Exception as e:
            logging.error(e)
            logging.error(f'Create store error, id: {vs_name}')
            if retrys == 0:
                logging.error(f'Failed to create store {vs_name}, retrys limit exceeded.')
                return False
            else:
                time.sleep(1)
                retrys -= 1
                logging.warning(f'Failed create store {vs_name}, retrys left: {retrys}')
        else:
            if result.status == 'completed':
                logging.info(f'Create store success, id: {vs_name}.')
                return result
            elif retrys == 0:
                logging.error(f'Failed to create store {vs_name}, retrys limit exceeded.')
                return False
            else:
                time.sleep(1)
                retrys -= 1
                logging.warning(f'Failed create store {vs_name}, retrys left: {retrys}')


def _rename_vs(vs_id, new_name):
    """Rename vector store to new_name."""
    retrys = retry_per_operation_count
    while True:
        try:
            result = client.vector_stores.update(vs_id, name=new_name, timeout=5)
        except Exception as e:
            logging.error(e)
            logging.error(f'Rename vector store error, id: {vs_id}')
            if retrys == 0:
                logging.error(f'Failed rename vector store {vs_id}, retrys limit exceeded.')
                return False
            else:
                time.sleep(1)
                retrys -= 1
                logging.warning(f'Failed rename vector store {vs_id}, retrys left: {retrys}')
        else:
            logging.info(f'Success rename vector store, id: {vs_id} to {new_name}.')
            return result


def _delete_vs(vs_id):
    retrys = retry_per_operation_count
    while True:
        try:
            result = client.vector_stores.delete(vs_id, timeout=5)
        except Exception as e:
            logging.error(e)
            logging.error(f'Delete vector store error, id: {vs_id}')
            if retrys == 0:
                logging.error(f'Failed delete vector store {vs_id}, retrys limit exceeded.')
                return False
            else:
                time.sleep(1)
                retrys -= 1
                logging.warning(f'Failed delete vector store {vs_id}, retrys left: {retrys}')
        else:
            if result.deleted:
                logging.info(f'Success delete vector store, id: {vs_id}.')
                return True
            elif retrys == 0:
                logging.error(f'Failed delete vector store {vs_id}, retrys limit exceeded.')
                return False
            else:
                time.sleep(1)
                retrys -= 1
                logging.warning(f'Failed delete vector store {vs_id}, retrys left: {retrys}')


def fail_clear(vs_id):
    """Delete vector store on failure."""
    logging.warning(f'Attempting to delete vector store: {vs_id}')
    del_vs = _delete_vs(vs_id)
    if not del_vs:
        logging.error(f'Failed to delete vector store, id: {vs_id}.')
    sys.exit(1)


if __name__ == '__main__':
    logging.info(f'Files to upload: {len(file_paths)}')
    new_vs_store = _create_vs()

    if not new_vs_store:
        logging.error('Failed to create vector store')
        sys.exit(1)

    # Upload and attach files using batch API
    uploaded_count = upload_and_attach_files(new_vs_store.id)
    total_files = len(file_paths)

    # Check result: all or nothing
    if uploaded_count == total_files:
        logging.info(f'✓ SUCCESS: All {uploaded_count}/{total_files} files uploaded successfully')

        # Rename vector store from temporary name to final name
        # Remove 'tmp_' prefix from the temporary store name
        final_vs_name = new_vs_store.name.replace('tmp_', '', 1)
        renamed_vs = _rename_vs(new_vs_store.id, final_vs_name)
        if not renamed_vs:
            logging.error('Failed to rename vector store!')
            fail_clear(new_vs_store.id)
    else:
        # Any failure - cleanup and exit
        logging.error(f'✗ FAILED: Upload incomplete ({uploaded_count}/{total_files} files). Cleaning up...')
        fail_clear(new_vs_store.id)
