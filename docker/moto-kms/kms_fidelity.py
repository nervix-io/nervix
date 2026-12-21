"""Start moto's server with Decrypt answering as AWS KMS does when a ciphertext does not open.

AWS KMS refuses a Decrypt with InvalidCiphertextException when the ciphertext is corrupted, and with
IncorrectKeyException when the request's KeyId names another key than the one the ciphertext was
encrypted under. Moto 5.2.7 answers AccessDeniedException in both cases when the key the ciphertext
refers to is not the requested one or does not exist, which is the answer AWS KMS gives a caller
that lacks permission, so a client could not tell either case from a denial. This launcher checks
the ciphertext's key reference first and answers as AWS KMS does. Every other request, and every
Decrypt that opens, runs moto's own code unchanged.
"""

import sys

from moto.kms import models
from moto.kms.exceptions import InvalidCiphertextException, KMSException
from moto.kms.utils import _deserialize_ciphertext_blob, decrypt
from moto.server import main


class IncorrectKeyException(KMSException):
    code = "IncorrectKeyException"
    message = (
        "The key ID in the request does not identify a CMK that can perform this operation."
    )


def decrypt_through_the_named_key(self, ciphertext_blob, encryption_context, key_id=None):
    """Moto's own Decrypt, with AWS KMS's answers for a corrupted ciphertext and another key."""
    try:
        referenced = _deserialize_ciphertext_blob(ciphertext_blob=ciphertext_blob).key_id
    except Exception:
        raise InvalidCiphertextException()
    if referenced not in self.keys:
        raise InvalidCiphertextException()
    if key_id is not None and self.any_id_to_key_id(key_id) != referenced:
        raise IncorrectKeyException()
    plaintext, actual_key_id = decrypt(
        master_keys=self.keys,
        ciphertext_blob=ciphertext_blob,
        encryption_context=encryption_context,
    )
    arn = self._get_enabled_key(actual_key_id).arn
    return plaintext, arn


models.KmsBackend.decrypt = decrypt_through_the_named_key

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
