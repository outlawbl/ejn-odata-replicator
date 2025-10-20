# EJN OData API Database Replicator

## Overview
This Python project automatically fetches and replicates public procurement data from the EJN (Electronic Public Procurement) OData API into a local SQLite database.

## Features
- Automatic API endpoint discovery
- Dynamic SQLite database creation
- Data synchronization with pagination support
- Metadata preservation
- Periodic update capabilities

## Requirements
- Python 3.x
- Required libraries (see `requirements.txt`)

## Usage
1. Clone the repository
2. Install dependencies
3. Run `ejn_replicator.py` for initial data retrieval
4. Use `sync_ejn.py` for periodic updates

## Recommended Synchronization
Add to crontab:
```
0 2 * * * /usr/bin/python3 /path/to/sync_ejn.py
```

## Ignored Files
```gitignore
# Byte-compiled / optimized / DLL files
__pycache__/
*.py[cod]
*$py.class

# SQLite databases
*.db

# Environment files
.env
venv/
```

## License
MIT License

Copyright (c) 2025 [Your Name]

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## Contributing
Contributions are welcome. Please open an issue or submit a pull request.