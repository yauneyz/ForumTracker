#!/usr/bin/env python3
"""
Convenience script to run the Forum Tracker from the project root.
"""

import sys
import os
from pathlib import Path

# Add src directory to path
project_root = Path(__file__).parent
src_path = project_root / "src"
sys.path.insert(0, str(src_path))

# Change to project directory
os.chdir(project_root)

# Import and run the main CLI
from main import main

if __name__ == "__main__":
    main()