# The AWS KMS emulator the storage-keys provisioning tests run against: moto 5.2.7, pinned by its
# digest, started through kms_fidelity.py, which answers a Decrypt of a corrupted ciphertext or one
# that names another key as AWS KMS does and changes nothing else.
FROM motoserver/moto:5.2.7@sha256:9d6a02f85c40484818cece7a5f54cb27ca4a5eabcfe395c8da1462dcd4997219

COPY docker/moto-kms/kms_fidelity.py /nervix/kms_fidelity.py

ENTRYPOINT ["python", "/nervix/kms_fidelity.py", "-H", "0.0.0.0"]
