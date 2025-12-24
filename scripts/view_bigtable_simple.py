"""
Simple BigTable Viewer using cbt CLI

View BigTable data using the cbt command-line tool.
This works better with the emulator in Docker than the Python client.

Run with:
    python scripts/view_bigtable_simple.py
    python scripts/view_bigtable_simple.py --table events
    python scripts/view_bigtable_simple.py --count
"""

import subprocess
import os
import argparse


def run_cbt(args):
    """Run cbt command and return output"""
    project = os.getenv('BIGTABLE_PROJECT_ID', 'local-project')
    instance = os.getenv('BIGTABLE_INSTANCE_ID', 'local-instance')

    cmd = ['cbt', f'-project={project}', f'-instance={instance}'] + args

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        return result.stdout, result.stderr, result.returncode
    except Exception as e:
        return '', str(e), 1


def list_tables():
    """List all BigTable tables"""
    print("=" * 80)
    print("BigTable Tables")
    print("=" * 80)

    stdout, stderr, code = run_cbt(['ls'])

    if code == 0:
        print(stdout)
    else:
        print(f"Error: {stderr}")

    print("=" * 80)


def count_rows(table='events'):
    """Count rows in a table"""
    print("=" * 80)
    print(f"Counting rows in table: {table}")
    print("=" * 80)

    stdout, stderr, code = run_cbt(['count', table])

    if code == 0:
        print(stdout)
    else:
        print(f"Error: {stderr}")
        print("\nMake sure the table exists. Run:")
        print("  python scripts/setup_bigtable_simple.py")

    print("=" * 80)


def read_rows(table='events', limit=10):
    """Read rows from a table"""
    print("=" * 80)
    print(f"Reading rows from table: {table}")
    print(f"Limit: {limit}")
    print("=" * 80)

    stdout, stderr, code = run_cbt(['read', table, f'count={limit}'])

    if code == 0 and stdout.strip():
        print(stdout)
        print("=" * 80)
        print(f"Showing up to {limit} rows")
    elif code == 0:
        print("No rows found.")
        print("\nTo add data, run:")
        print("  1. python pipelines/06_pubsub_to_bigtable.py --mode=publish")
        print("  2. python pipelines/06_pubsub_to_bigtable.py --mode=process")
    else:
        print(f"Error: {stderr}")
        print("\nMake sure:")
        print("  1. BigTable emulator is running (docker-compose ps)")
        print("  2. Tables are created (python scripts/setup_bigtable_simple.py)")

    print("=" * 80)


def lookup_row(table, row_key):
    """Lookup a specific row by key"""
    print("=" * 80)
    print(f"Looking up row: {row_key}")
    print(f"In table: {table}")
    print("=" * 80)

    stdout, stderr, code = run_cbt(['lookup', table, row_key])

    if code == 0 and stdout.strip():
        print(stdout)
    elif code == 0:
        print(f"Row '{row_key}' not found")
    else:
        print(f"Error: {stderr}")

    print("=" * 80)


def main():
    parser = argparse.ArgumentParser(description='View BigTable data using cbt')
    parser.add_argument('--table', default='events', help='Table name (default: events)')
    parser.add_argument('--limit', type=int, default=10, help='Max rows to show (default: 10)')
    parser.add_argument('--list', action='store_true', help='List all tables')
    parser.add_argument('--count', action='store_true', help='Count rows in table')
    parser.add_argument('--lookup', help='Lookup specific row by key')

    args = parser.parse_args()

    print()
    print(f"Project: {os.getenv('BIGTABLE_PROJECT_ID', 'local-project')}")
    print(f"Instance: {os.getenv('BIGTABLE_INSTANCE_ID', 'local-instance')}")
    print(f"Emulator: {os.getenv('BIGTABLE_EMULATOR_HOST', 'Not set')}")
    print()

    if args.list:
        list_tables()
    elif args.count:
        count_rows(args.table)
    elif args.lookup:
        lookup_row(args.table, args.lookup)
    else:
        read_rows(args.table, args.limit)


if __name__ == '__main__':
    main()
