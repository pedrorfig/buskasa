# Load São Paulo's ITBI open data (registered home sales) into the database,
# summed up per building and per stretch of street. Run monthly by
# .github/workflows/itbi.yml; does nothing when no file changed.
import argparse
import json
import logging
import os

from dotenv import load_dotenv

# Load credentials before src.database creates its engine on import
load_dotenv()

from src import itbi  # noqa: E402

logging.basicConfig(format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true",
                        help="Reload even if no file changed since the last load")
    parser.add_argument("--dry-run", action="store_true",
                        help="Read and sum up the files without writing to the database")
    args = parser.parse_args(argv)
    done = itbi.load(force=args.force, dry_run=args.dry_run)
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("## ITBI load\n\n| | |\n|---|---|\n")
            for key, value in done.items():
                shown = f"{value:,}" if isinstance(value, int) else value
                f.write(f"| {key.replace('_', ' ')} | {shown} |\n")
    print(json.dumps(done))


if __name__ == "__main__":
    main()
