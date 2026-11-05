#!/usr/bin/env python3
import sys
import argparse
from pathlib import Path

# Import the merge_retry_results function from the existing debug tool
sys.path.insert(0, str(Path(__file__).resolve().parent / "debug"))
try:
    from extract_failed_cells import merge_retry_results
except ImportError:
    print("Error: Could not import merge_retry_results from debug/extract_failed_cells.py", file=sys.stderr)
    sys.exit(1)

def main():
    parser = argparse.ArgumentParser(
        description="Merge retry output files into the original batch output."
    )
    parser.add_argument(
        "batch_path", 
        type=Path, 
        help="Path to the batch directory (e.g., Special_spin_Wetland_split/batch_26)"
    )
    
    args = parser.parse_args()
    batch_path = args.batch_path.resolve()
    retry_path = batch_path / "retry"
    
    if not batch_path.exists() or not batch_path.is_dir():
        print(f"Error: Batch directory does not exist or is not a directory: {batch_path}", file=sys.stderr)
        sys.exit(1)
        
    if not retry_path.exists() or not retry_path.is_dir():
        print(f"Error: Retry directory does not exist inside batch: {retry_path}", file=sys.stderr)
        sys.exit(1)
        
    print(f"Merging retry results for {batch_path.name}...")
    success, stats = merge_retry_results(batch_path, retry_path, dry_run=False)
    
    if success:
        print(f"\nSuccessfully merged retry outputs into {batch_path}/output/")
        if 'retry_failed' in stats and stats['retry_failed'] > 0:
            print(f"Note: {stats['retry_failed']} cells still failed in the retry batch, but their outputs were merged anyway.")
    else:
        print("\nFailed to merge retry outputs.", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
