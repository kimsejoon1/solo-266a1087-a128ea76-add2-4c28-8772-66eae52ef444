"""WAL recovery coverage verifier.

Verifies, after a primary switchover, how far the existing verified base
backups plus the two local WAL archives can replay PostgreSQL to, along the
target timeline's fork history.
"""

__version__ = "0.1.0"
