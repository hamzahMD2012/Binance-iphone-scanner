#!/usr/bin/env python3
"""Generate VAPID keys for Web Push. Keep the private key secret."""
import base64
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import serialization

def b64u(b): return base64.urlsafe_b64encode(b).decode().rstrip('=')
key=ec.generate_private_key(ec.SECP256R1())
priv=key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()
pub=key.public_key().public_bytes(serialization.Encoding.X962,serialization.PublicFormat.UncompressedPoint)
print('VAPID_PUBLIC_KEY='+b64u(pub))
print('VAPID_PRIVATE_KEY='+priv.replace('\n','\\n'))
print('VAPID_SUBJECT=mailto:you@example.com')
