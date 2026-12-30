#!/bin/bash
set -e

# The paths below are relative to the repository root.
cd "$(dirname "$0")/../.."

# Ensure dependencies
if ! python3 -c "import faker, numpy" &> /dev/null; then
    echo "Installing python dependencies..."
    python3 -m pip install faker numpy
fi

# 1. Generate Data
echo "Generating synthetic data..."
# Run generator from its directory so data ends up in demos/demo01/data
(cd demos/demo01 && python3 generate_data.py)

# 2. Build Uni
echo "Building Uni..."
cargo build --release -p uni-cli
UNI="${CARGO_TARGET_DIR:-target}/release/uni"

# 3. Import Data
echo "Importing data..."
rm -rf demos/demo01/storage
"$UNI" import semantic-scholar \
  --papers demos/demo01/data/papers.jsonl \
  --citations demos/demo01/data/citations.jsonl \
  --output demos/demo01/storage

# 4. Run Queries
echo "Running Queries..."

echo "--- Query 1: Find Seed Paper ---"
"$UNI" query "MATCH (p:Paper) WHERE p.title = 'Attention Is All You Need' RETURN p.title, p.year" --path demos/demo01/storage

echo "--- Query 2: Structural Search (Papers cited by Seed) ---"
"$UNI" query "MATCH (seed:Paper)-[:CITES]->(cited:Paper) WHERE seed.title = 'Attention Is All You Need' RETURN cited.title, cited.year LIMIT 5" --path demos/demo01/storage

# A 768-number vector does not fit on a command line.
echo "For the vector search, see Act 3 of demos/demo01/DEMO_WALKTHROUGH.md."

echo "Demo Complete!"
