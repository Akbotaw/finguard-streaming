import csv
import sys
from pathlib import Path

# Usage: python update_csv_email.py your_email@gmail.com
# All generated customers get this email, so alert emails arrive in your inbox.
if len(sys.argv) != 2:
    sys.exit("Usage: python update_csv_email.py <your_email>")
EMAIL = sys.argv[1]

files = [
    Path('data/customers.csv'),
    Path('data/merchants.csv'),
]

for path in files:
    with path.open('r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames + ['email']
        rows = list(reader)

    for row in rows:
        row['email'] = EMAIL

    with path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f'Updated {path} with {len(rows)} rows; header={fieldnames}')
