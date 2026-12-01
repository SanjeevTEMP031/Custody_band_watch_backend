"""
Call-time access to the facade module app.services.firestore_service.

Mixin code reads LOCAL_DB, BASE_DIR, is_firebase_active and get_firestore_client through
the facade so that runtime overrides and unittest.mock patches of those module attributes
(e.g. patch("app.services.firestore_service.LOCAL_DB")) keep applying after the split.
"""
import sys

_FACADE = __name__.rsplit(".", 2)[0] + ".firestore_service"


def _core():
    return sys.modules[_FACADE]
