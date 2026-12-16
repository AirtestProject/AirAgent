"""Langfuse secret key 加解密，复用平台主密钥派生的 Fernet。"""
from agent.utils.signing import _fernet


def encrypt_secret(plaintext):
    """明文 → Fernet 密文字符串。空值返回空串。"""
    if not plaintext:
        return ''
    return _fernet().encrypt(plaintext.encode('utf-8')).decode('utf-8')


def decrypt_secret(ciphertext):
    """Fernet 密文字符串 → 明文。空值返回空串。"""
    if not ciphertext:
        return ''
    return _fernet().decrypt(ciphertext.encode('utf-8')).decode('utf-8')


def mask_secret(ciphertext):
    """脱敏：有值返回固定掩码，无值返回空串。"""
    return '******' if ciphertext else ''
