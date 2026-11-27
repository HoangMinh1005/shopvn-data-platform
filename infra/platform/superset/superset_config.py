"""Local-only Superset metastore and connection security configuration."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/shopvn_meta.db?check_same_thread=false"
SQLALCHEMY_TRACK_MODIFICATIONS = False
TALISMAN_ENABLED = False  # Loopback-only HTTP; production TLS/auth are outside this stage.
WTF_CSRF_ENABLED = True
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": False}
