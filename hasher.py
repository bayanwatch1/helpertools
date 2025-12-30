#!/usr/bin/env python3
"""
Recursive folder scanner and hash table generator with asyncio concurrency control.
"""

import argparse
import asyncio
import hashlib
import logging
import os
import zlib
from datetime import datetime
from pathlib import Path
from typing import List, Tuple, Optional


async def setup_logging(log_file: str) -> None:
    """Setup logging configuration asynchronously."""
    logging.basicConfig(
        level=logging.INFO,
        format='[%(levelname)s] %(asctime)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler()
        ]
    )


async def compute_file_hashes(file_path: str) -> Tuple[int, str, str, str]:
    """
    Compute MD5, SHA256, and CRC32 hashes for a file asynchronously.
    
    Returns:
        Tuple of (filesize, md5_hex, sha256_hex, crc32_hex)
    """
    md5_hash = hashlib.md5()
    sha256_hash = hashlib.sha256()
    crc32_value = 0
    file_size = 0
    
    try:
        # Run file reading in executor to avoid blocking
        loop = asyncio.get_event_loop()
        
        def read_and_hash():
            nonlocal file_size, crc32_value
            md5_h = hashlib.md5()
            sha256_h = hashlib.sha256()
            crc32_v = 0
            size = 0
            
            with open(file_path, 'rb') as f:
                while chunk := f.read(8192):
                    size += len(chunk)
                    md5_h.update(chunk)
                    sha256_h.update(chunk)
                    crc32_v = zlib.crc32(chunk, crc32_v)
            
            return size, md5_h.hexdigest(), sha256_h.hexdigest(), format(crc32_v & 0xFFFFFFFF, '08x')
        
        result = await loop.run_in_executor(None, read_and_hash)
        return result
        
    except Exception as e:
        await async_log(f"Error hashing file {file_path}: {e}", level='error')
        return 0, '', '', ''


async def async_log(message: str, level: str = 'info') -> None:
    """Async wrapper for logging."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, lambda: getattr(logging, level)(message))


async def scan_directory(directory: str, semaphore: asyncio.Semaphore) -> List[str]:
    """
    Scan a single directory for files and subdirectories asynchronously.
    
    Returns:
        List of full paths to items in the directory
    """
    async with semaphore:
        try:
            loop = asyncio.get_event_loop()
            items = await loop.run_in_executor(None, os.listdir, directory)
            full_paths = [os.path.join(directory, item) for item in items]
            return full_paths
        except Exception as e:
            await async_log(f"Error scanning directory {directory}: {e}", level='error')
            return []


async def recursive_scan_folders(root_dir: str, folder_semaphore: asyncio.Semaphore) -> List[str]:
    """
    Recursively scan all folders and collect all file paths.
    Scans 5 folders at a time (controlled by folder_semaphore).
    ALWAYS continues scanning subfolders even if parent folders are empty.
    """
    all_files = []
    folders_to_scan = [root_dir]
    scanned_folders = set()
    
    await async_log(f"Starting scan from root: {root_dir}", level='info')
    
    while folders_to_scan:
        # Process up to 5 folders concurrently
        current_batch = []
        for folder in folders_to_scan[:5]:
            if folder not in scanned_folders:
                current_batch.append(folder)
                scanned_folders.add(folder)
        
        folders_to_scan = folders_to_scan[5:]
        
        if not current_batch:
            continue
        
        # Scan all folders in current batch concurrently
        await async_log(f"Scanning {len(current_batch)} folders...", level='info')
        scan_tasks = [scan_directory(folder, folder_semaphore) for folder in current_batch]
        results = await asyncio.gather(*scan_tasks)
        
        # Separate files and new folders - ALWAYS add subfolders to queue
        for folder_path, items in zip(current_batch, results):
            files_in_folder = []
            subfolders = []
            
            for item_path in items:
                loop = asyncio.get_event_loop()
                is_file = await loop.run_in_executor(None, os.path.isfile, item_path)
                is_dir = await loop.run_in_executor(None, os.path.isdir, item_path)
                
                if is_file:
                    files_in_folder.append(item_path)
                elif is_dir:
                    subfolders.append(item_path)
            
            # ALWAYS add subfolders to scan queue regardless of file presence
            if subfolders:
                await async_log(f"Found {len(subfolders)} subfolders in {folder_path}, adding to scan queue", level='info')
                folders_to_scan.extend(subfolders)
            
            # Add files if found
            if files_in_folder:
                await async_log(f"Found {len(files_in_folder)} files in {folder_path}", level='info')
                all_files.extend(files_in_folder)
            
            # Log empty folders without files or subfolders
            if not files_in_folder and not subfolders:
                await async_log(f"Empty folder (no files or subfolders): {folder_path}", level='info')
    
    await async_log(f"Scan complete. Total folders scanned: {len(scanned_folders)}, Total files found: {len(all_files)}", level='info')
    return all_files


async def process_file(file_path: str, root_dir: str, semaphore: asyncio.Semaphore) -> Optional[Tuple[str, int, str, str, str]]:
    """
    Process a single file: compute hashes with semaphore control.
    
    Returns:
        Tuple of (relative_path, filesize, md5, sha256, crc32) or None on error
    """
    async with semaphore:
        await async_log(f"Processing: {file_path}", level='info')
        
        try:
            # Get relative path
            loop = asyncio.get_event_loop()
            rel_path = await loop.run_in_executor(None, os.path.relpath, file_path, root_dir)
            
            # Compute hashes
            filesize, md5_hash, sha256_hash, crc32_hash = await compute_file_hashes(file_path)
            
            if not md5_hash:  # Error occurred
                return None
            
            await async_log(f"Completed: {rel_path}", level='info')
            return (rel_path, filesize, md5_hash, sha256_hash, crc32_hash)
            
        except Exception as e:
            await async_log(f"Error processing file {file_path}: {e}", level='error')
            return None


async def write_tsv_line(file_handle, data: Tuple[str, int, str, str, str]) -> None:
    """Write a single line to TSV file asynchronously."""
    loop = asyncio.get_event_loop()
    rel_path, filesize, md5_hash, sha256_hash, crc32_hash = data
    line = f"{rel_path}\t{filesize}\t{md5_hash}\t{sha256_hash}\t{crc32_hash}\n"
    await loop.run_in_executor(None, file_handle.write, line)


async def generate_hash_table(
    root_dir: str,
    file_concurrency: int,
    folder_concurrency: int = 5
) -> None:
    """
    Main async function to generate hash table for all files in directory tree.
    """
    # Generate timestamp and filenames
    timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    folder_name = os.path.basename(os.path.abspath(root_dir))
    tsv_filename = f"{timestamp}_{folder_name}_hashtable.tsv"
    log_filename = f"{timestamp}_{folder_name}_hashtable_logs.logs"
    
    # Setup logging
    await setup_logging(log_filename)
    await async_log(f"Starting hash table generation for: {root_dir}", level='info')
    await async_log(f"File concurrency: {file_concurrency}", level='info')
    await async_log(f"Folder concurrency: {folder_concurrency}", level='info')
    
    # Create semaphores
    file_semaphore = asyncio.Semaphore(file_concurrency)
    folder_semaphore = asyncio.Semaphore(folder_concurrency)
    
    # Scan all folders recursively to get file list
    await async_log("Starting recursive folder scan...", level='info')
    all_files = await recursive_scan_folders(root_dir, folder_semaphore)
    await async_log(f"Found {len(all_files)} files to process", level='info')
    
    if not all_files:
        await async_log("No files found to process", level='warn')
        return
    
    # Open TSV file and write header
    loop = asyncio.get_event_loop()
    
    def open_file():
        return open(tsv_filename, 'w', encoding='utf-8')
    
    tsv_file = await loop.run_in_executor(None, open_file)
    
    try:
        # Write header
        header = "relative_filename\tfilesize\tmd5\tsha256\tcrc32\n"
        await loop.run_in_executor(None, tsv_file.write, header)
        
        # Process all files concurrently with semaphore control
        await async_log("Starting file processing...", level='info')
        tasks = [process_file(file_path, root_dir, file_semaphore) for file_path in all_files]
        results = await asyncio.gather(*tasks)
        
        # Write results to TSV
        successful = 0
        failed = 0
        for result in results:
            if result:
                await write_tsv_line(tsv_file, result)
                successful += 1
            else:
                failed += 1
        
        await async_log(f"Processing complete: {successful} successful, {failed} failed", level='info')
        await async_log(f"Hash table saved to: {tsv_filename}", level='info')
        await async_log(f"Logs saved to: {log_filename}", level='info')
        
    finally:
        await loop.run_in_executor(None, tsv_file.close)


async def main() -> None:
    """Main entry point with argument parsing."""
    parser = argparse.ArgumentParser(
        description='Generate recursive hash table for folder contents with async concurrency control'
    )
    parser.add_argument(
        'folder',
        help='Root folder to scan recursively'
    )
    parser.add_argument(
        '--file-concurrency-number',
        type=int,
        default=20,
        help='Number of files to process concurrently (default: 20)'
    )
    parser.add_argument(
        '--folder-concurrency-number',
        type=int,
        default=5,
        help='Number of folders to scan concurrently (default: 5)'
    )
    
    args = parser.parse_args()
    
    # Validate folder exists
    if not os.path.isdir(args.folder):
        print(f"Error: {args.folder} is not a valid directory")
        return
    
    # Run the hash table generation
    await generate_hash_table(
        args.folder,
        args.file_concurrency_number,
        args.folder_concurrency_number
    )


if __name__ == '__main__':
    asyncio.run(main())