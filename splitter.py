#!/usr/bin/env python3
import asyncio
import argparse
import logging
import os
import shutil
import zipfile
from pathlib import Path
from datetime import datetime

# DEBUG MODE - Change this to False for production
DEBUG_MODE = True

# DEFAULT CONSTANTS
OUTSUBFOLDER_SIZE_LIMIT = 2 * 1024 * 1024 * 1024  # 2GB in bytes
INSUBFOLDERS_CONCURRENT = 2  # Process 5 insubfolders at a time
FILES_CONCURRENT_PER_INSUBFOLDER = 10  # Process 10 files at a time per insubfolder

# Generate timestamp for log file
LOG_TIMESTAMP = datetime.now().strftime('%Y%m%d-%H%M%S,%f')[:-3]  # Milliseconds
LOG_FILENAME = f"{LOG_TIMESTAMP}.logsplit.log"

# Configure logging with custom format
class CustomFormatter(logging.Formatter):
    def format(self, record):
        # ISO format: YYYYMMDD-HHMMSS,SSS
        timestamp = datetime.now().strftime('%Y%m%d-%H%M%S,%f')[:-3]  # Milliseconds
        return f"[{timestamp}] [{record.levelname}] {record.getMessage()}"

logger = logging.getLogger(__name__)

# Console handler
console_handler = logging.StreamHandler()
console_handler.setFormatter(CustomFormatter())
logger.addHandler(console_handler)

# File handler
file_handler = logging.FileHandler(LOG_FILENAME, encoding='utf-8')
file_handler.setFormatter(CustomFormatter())
logger.addHandler(file_handler)

logger.setLevel(logging.DEBUG if DEBUG_MODE else logging.INFO)

# Try to import tqdm
try:
    from tqdm import tqdm
    TQDM_AVAILABLE = True
except ImportError:
    TQDM_AVAILABLE = False


class GlobalProgressTracker:
    """Track overall progress across all insubfolders"""
    def __init__(self, total_insubfolders):
        self.total_insubfolders = total_insubfolders
        self.completed_insubfolders = 0
        self.lock = asyncio.Lock()
    
    async def increment_insubfolder(self):
        """Increment count when an insubfolder completes"""
        async with self.lock:
            self.completed_insubfolders += 1
    
    async def get_progress(self):
        """Get current insubfolder progress"""
        async with self.lock:
            return (self.completed_insubfolders, self.total_insubfolders)


class InsubfolderProgressTracker:
    """Track progress for a specific insubfolder being processed"""
    def __init__(self, insubfolder_name, total_files, global_tracker):
        self.insubfolder_name = insubfolder_name
        self.total_files = total_files
        self.completed_files = 0
        self.global_tracker = global_tracker
        self.lock = asyncio.Lock()
    
    async def increment_file(self):
        """Increment file count when a file copy completes"""
        async with self.lock:
            self.completed_files += 1
    
    async def get_file_progress(self):
        """Get current file progress for this insubfolder"""
        async with self.lock:
            return (self.completed_files, self.total_files)
    
    async def get_full_progress(self):
        """Get both file and insubfolder progress for logging"""
        insubfolder_num, insubfolder_total = await self.global_tracker.get_progress()
        file_num, file_total = await self.get_file_progress()
        return (file_num, file_total, insubfolder_num, insubfolder_total)


def detect_insubfolders(infolder_path):
    """
    Auto-detect insubfolders to process based on directory structure.
    
    If infolder has no subdirectories (only files), return [(infolder, basename)].
    If infolder has subdirectories, return [(insubfolder, insubfolder_name), ...] for each subdir (1 level deep only).
    
    Args:
        infolder_path: Path to the input folder containing insubfolders
    
    Returns:
        List of tuples (insubfolder_path, insubfolder_name)
    """
    infolder_path = Path(infolder_path)
    
    if not infolder_path.is_dir():
        logger.error(f"[ERROR] | {infolder_path} is not a directory")
        return []
    
    # Get immediate subdirectories (1 level deep only) - these are insubfolders
    insubfolders = [d for d in infolder_path.iterdir() if d.is_dir()]
    
    if not insubfolders:
        # No subdirectories, treat the infolder itself as a single insubfolder
        insubfolder_name = infolder_path.name
        logger.info(f"[AUTODETECT] | No subdirectories found. Using infolder as basename: {insubfolder_name}")
        return [(infolder_path, insubfolder_name)]
    else:
        # Has subdirectories, each is an insubfolder to process
        result = []
        for insubfolder in insubfolders:
            insubfolder_name = insubfolder.name
            result.append((insubfolder, insubfolder_name))
        logger.info(f"[AUTODETECT] | Found {len(result)} insubfolders to process")
        for insubfolder, insubfolder_name in result:
            logger.info(f"[AUTODETECT] |   - {insubfolder_name} ({insubfolder})")
        return result


async def copy_file_async(src_path, dst_path, file_semaphore, progress_tracker):
    """
    Copy a single file asynchronously.
    
    Args:
        src_path: Source file path
        dst_path: Destination file path
        file_semaphore: Semaphore to limit concurrent file operations
        progress_tracker: InsubfolderProgressTracker for this insubfolder
    """
    async with file_semaphore:
        # Get progress for logging
        file_num, file_total, insubfolder_num, insubfolder_total = await progress_tracker.get_full_progress()
        
        insubfolder_pct = (insubfolder_num / insubfolder_total * 100) if insubfolder_total > 0 else 0
        file_pct = (file_num / file_total * 100) if file_total > 0 else 0
        
        logger.info(
            f"[FILECOPY] [START] | Insubfolder [{insubfolder_num}/{insubfolder_total}] {insubfolder_pct:.2f}% | "
            f"File [{file_num}/{file_total}] {file_pct:.2f}% | {progress_tracker.insubfolder_name} | {src_path.name}"
        )
        
        # Run the blocking copy operation in executor to avoid blocking event loop
        await asyncio.to_thread(shutil.copy2, src_path, dst_path)
        
        # Update progress
        await progress_tracker.increment_file()
        
        # Get updated progress for logging
        file_num, file_total, insubfolder_num, insubfolder_total = await progress_tracker.get_full_progress()
        insubfolder_pct = (insubfolder_num / insubfolder_total * 100) if insubfolder_total > 0 else 0
        file_pct = (file_num / file_total * 100) if file_total > 0 else 0
        
        logger.info(
            f"[FILECOPY] [END] | Insubfolder [{insubfolder_num}/{insubfolder_total}] {insubfolder_pct:.2f}% | "
            f"File [{file_num}/{file_total}] {file_pct:.2f}% | {progress_tracker.insubfolder_name} | {src_path.name}"
        )


async def zip_outsubfolder_async(outsubfolder_path, zip_semaphore, delete_after=False):
    """
    Zip an outsubfolder asynchronously - includes only folder contents, not the folder itself.
    
    Args:
        outsubfolder_path: Path to the outsubfolder to zip
        zip_semaphore: Semaphore to limit concurrent zip operations
        delete_after: If True, delete the outsubfolder after zipping
    
    Returns:
        Path to the created zip file
    """
    async with zip_semaphore:
        outsubfolder_path = Path(outsubfolder_path)
        zip_path = outsubfolder_path.parent / f"{outsubfolder_path.name}.zip"
        
        logger.info(f"[ZIP] [START] | {outsubfolder_path.name} -> {zip_path.name}")
        
        def _zip_folder():
            """Blocking zip operation to run in thread executor"""
            # Collect all files first for progress tracking
            all_files = []
            for root, _, files in os.walk(outsubfolder_path):
                for file in files:
                    all_files.append(os.path.join(root, file))
            
            if TQDM_AVAILABLE:
                pbar = tqdm(total=len(all_files), desc=f"Zipping {outsubfolder_path.name}", unit="files")
            
            with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
                for file_path in all_files:
                    # Use relative path from inside the folder, not including the folder name itself
                    arcname = os.path.relpath(file_path, outsubfolder_path)
                    zipf.write(file_path, arcname)
                    if TQDM_AVAILABLE:
                        pbar.update(1)
            
            if TQDM_AVAILABLE:
                pbar.close()
        
        # Run zip operation in thread executor
        await asyncio.to_thread(_zip_folder)
        logger.info(f"[ZIP] [END] | {zip_path.name}")
        
        # Delete the outsubfolder after zipping if requested
        if delete_after:
            logger.info(f"[DELETE] [START] | Deleting outsubfolder {outsubfolder_path.name}")
            await asyncio.to_thread(shutil.rmtree, outsubfolder_path)
            logger.info(f"[DELETE] [END] | Deleted outsubfolder {outsubfolder_path.name}")
        
        return zip_path


async def process_insubfolder_async(insubfolder_path, insubfolder_name, output_base, 
                                    insubfolder_semaphore, file_semaphore, zip_semaphore,
                                    global_tracker, delete_source=False, zip_output=False, 
                                    delete_outsubfolders=False):
    """
    Process a single insubfolder: split into 2GB outsubfolders, copy files, optionally zip and delete.
    
    Args:
        insubfolder_path: Path to the insubfolder to process
        insubfolder_name: Name of the insubfolder (used for naming output)
        output_base: Base output directory path
        insubfolder_semaphore: Semaphore to limit concurrent insubfolder processing
        file_semaphore: Semaphore to limit concurrent file operations per insubfolder
        zip_semaphore: Semaphore to limit concurrent zip operations
        global_tracker: GlobalProgressTracker for overall progress
        delete_source: If True, delete source insubfolder after copying
        zip_output: If True, zip each outsubfolder
        delete_outsubfolders: If True, delete outsubfolders after zipping
    """
    async with insubfolder_semaphore:
        insubfolder_path = Path(insubfolder_path)
        
        # Log start of insubfolder processing
        insubfolder_num, insubfolder_total = await global_tracker.get_progress()
        insubfolder_pct = (insubfolder_num / insubfolder_total * 100) if insubfolder_total > 0 else 0
        logger.info(
            f"[INSUBFOLDER] [START] | [{insubfolder_num}/{insubfolder_total}] {insubfolder_pct:.2f}% | {insubfolder_name}"
        )
        
        # Create output directory for this insubfolder
        output_base = Path(output_base)
        output_base.mkdir(parents=True, exist_ok=True)
        
        # Collect all files with their sizes from the insubfolder
        files = []
        for root, _, filenames in os.walk(insubfolder_path):
            for filename in filenames:
                file_path = Path(root) / filename
                try:
                    size = file_path.stat().st_size
                    files.append((file_path, size))
                except OSError as e:
                    logger.error(f"[ERROR] | Error accessing {file_path}: {e}")
        
        # Create progress tracker for this insubfolder
        progress_tracker = InsubfolderProgressTracker(insubfolder_name, len(files), global_tracker)
        
        # Split files into chunks (outsubfolders) of max OUTSUBFOLDER_SIZE_LIMIT (2GB)
        outsubfolder_chunks = []
        current_chunk = []
        current_size = 0
        
        for file_path, size in files:
            # If adding this file exceeds limit and we have files in current chunk, start new chunk
            if current_size + size > OUTSUBFOLDER_SIZE_LIMIT and current_chunk:
                outsubfolder_chunks.append(current_chunk)
                current_chunk = []
                current_size = 0
            
            current_chunk.append((file_path, size))
            current_size += size
        
        # Add remaining files as last chunk
        if current_chunk:
            outsubfolder_chunks.append(current_chunk)
        
        # Copy files to outsubfolders concurrently
        file_copy_tasks = []
        outsubfolder_paths = []
        
        for chunk_idx, chunk in enumerate(outsubfolder_chunks, start=0):
            # Create outsubfolder name: insubfolder_name.001.00, insubfolder_name.001.01, etc.
            outsubfolder_name = f"{insubfolder_name}.001.{chunk_idx:02d}"
            outsubfolder_path = output_base / outsubfolder_name
            outsubfolder_path.mkdir(parents=True, exist_ok=True)
            outsubfolder_paths.append(outsubfolder_path)
            
            # Create copy tasks for all files in this chunk
            for file_path, _ in chunk:
                # Preserve directory structure within the outsubfolder
                rel_path = file_path.relative_to(insubfolder_path)
                dst_path = outsubfolder_path / rel_path
                dst_path.parent.mkdir(parents=True, exist_ok=True)
                
                # Create async copy task (will be limited by file_semaphore)
                task = copy_file_async(file_path, dst_path, file_semaphore, progress_tracker)
                file_copy_tasks.append(task)
        
        # Execute all file copy tasks concurrently (limited by file_semaphore)
        await asyncio.gather(*file_copy_tasks)
        
        # Update global progress
        await global_tracker.increment_insubfolder()
        insubfolder_num, insubfolder_total = await global_tracker.get_progress()
        insubfolder_pct = (insubfolder_num / insubfolder_total * 100) if insubfolder_total > 0 else 0
        logger.info(
            f"[INSUBFOLDER] [END] | [{insubfolder_num}/{insubfolder_total}] {insubfolder_pct:.2f}% | {insubfolder_name}"
        )
        
        # Zip each outsubfolder if requested
        if zip_output:
            zip_tasks = []
            for outsubfolder_path in outsubfolder_paths:
                task = zip_outsubfolder_async(outsubfolder_path, zip_semaphore, delete_after=delete_outsubfolders)
                zip_tasks.append(task)
            
            # Execute all zip tasks concurrently (limited by zip_semaphore)
            await asyncio.gather(*zip_tasks)
        
        # Delete source insubfolder after successful copy if requested
        if delete_source:
            logger.info(f"[DELETE] [START] | Deleting source insubfolder {insubfolder_name}")
            await asyncio.to_thread(shutil.rmtree, insubfolder_path)
            logger.info(f"[DELETE] [END] | Deleted source insubfolder {insubfolder_name}")


async def main():
    parser = argparse.ArgumentParser(
        description='Split insubfolders into 2GB outsubfolders with true async parallel processing'
    )
    parser.add_argument(
        'infolder_paths',
        nargs='+',
        help='Input folder paths (auto-detects insubfolders within each)'
    )
    parser.add_argument(
        '--output',
        default='./out.split',
        help='Output directory (default: ./out.split)'
    )
    parser.add_argument(
        '--insubfolder-concurrency',
        type=int,
        default=INSUBFOLDERS_CONCURRENT,
        help=f'Maximum concurrent insubfolder operations (default: {INSUBFOLDERS_CONCURRENT})'
    )
    parser.add_argument(
        '--file-concurrency',
        type=int,
        default=FILES_CONCURRENT_PER_INSUBFOLDER,
        help=f'Maximum concurrent file operations per insubfolder (default: {FILES_CONCURRENT_PER_INSUBFOLDER})'
    )
    parser.add_argument(
        '--delete-toggle', '-d',
        action='store_true' if DEBUG_MODE else 'store_false',
        default=False if DEBUG_MODE else True,
        help=f'Toggle delete source insubfolders (default: {"disabled" if DEBUG_MODE else "enabled"} in {"DEBUG" if DEBUG_MODE else "PRODUCTION"} mode)'
    )
    parser.add_argument(
        '--zip-toggle', '-z',
        action='store_true' if DEBUG_MODE else 'store_false',
        default=False if DEBUG_MODE else True,
        help=f'Toggle zip outsubfolders (default: {"disabled" if DEBUG_MODE else "enabled"} in {"DEBUG" if DEBUG_MODE else "PRODUCTION"} mode)'
    )
    parser.add_argument(
        '--subfolder-switch', '-s',
        action='store_true',
        default=True if DEBUG_MODE else False,
        help=f'Delete outsubfolders after zipping (default: {"enabled" if DEBUG_MODE else "disabled"} in {"DEBUG" if DEBUG_MODE else "PRODUCTION"} mode)'
    )
    
    args = parser.parse_args()
    
    # Log current configuration
    logger.info(f"[CONFIG] | Running in {'DEBUG' if DEBUG_MODE else 'PRODUCTION'} mode")
    logger.info(f"[CONFIG] | Log file: {LOG_FILENAME}")
    logger.info(f"[CONFIG] | Outsubfolder size limit: {OUTSUBFOLDER_SIZE_LIMIT / (1024**3):.2f} GB")
    logger.info(f"[CONFIG] | Insubfolder concurrency: {args.insubfolder_concurrency}")
    logger.info(f"[CONFIG] | File concurrency per insubfolder: {args.file_concurrency}")
    logger.info(f"[CONFIG] | Delete source insubfolders: {args.delete_toggle}")
    logger.info(f"[CONFIG] | Zip outsubfolders: {args.zip_toggle}")
    logger.info(f"[CONFIG] | Delete outsubfolders after zipping: {args.subfolder_switch}")
    
    # Create semaphores for controlling concurrency
    insubfolder_semaphore = asyncio.Semaphore(args.insubfolder_concurrency)
    # Note: file_semaphore is shared across all insubfolders, so total concurrent files = 
    # insubfolder_concurrency * file_concurrency (e.g., 5 * 10 = 50 max concurrent file operations)
    file_semaphore = asyncio.Semaphore(args.file_concurrency)
    # Zip operations share same semaphore as insubfolders for simplicity
    zip_semaphore = asyncio.Semaphore(args.insubfolder_concurrency)
    
    # Auto-detect insubfolders from all input infolder paths
    all_insubfolders = []
    for infolder_path in args.infolder_paths:
        detected_insubfolders = detect_insubfolders(infolder_path)
        all_insubfolders.extend(detected_insubfolders)
    
    if not all_insubfolders:
        logger.error("[ERROR] | No valid insubfolders to process")
        return
    
    # Create global progress tracker
    global_tracker = GlobalProgressTracker(len(all_insubfolders))
    
    # Process all insubfolders concurrently (limited by insubfolder_semaphore)
    insubfolder_tasks = []
    for insubfolder_path, insubfolder_name in all_insubfolders:
        task = process_insubfolder_async(
            insubfolder_path,
            insubfolder_name,
            args.output,
            insubfolder_semaphore,
            file_semaphore,
            zip_semaphore,
            global_tracker,
            args.delete_toggle,
            args.zip_toggle,
            args.subfolder_switch
        )
        insubfolder_tasks.append(task)
    
    # Wait for all insubfolder processing to complete
    await asyncio.gather(*insubfolder_tasks)
    
    logger.info("[COMPLETE] | All insubfolders processed successfully")
    logger.info(f"[COMPLETE] | Log saved to: {LOG_FILENAME}")


if __name__ == '__main__':
    asyncio.run(main())