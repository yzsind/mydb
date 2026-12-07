"""Native Linux release architecture and ABI contracts."""

ARCHITECTURES = {
    'x86_64': {
        'target': 'x86_64-unknown-linux-gnu',
        'platform': 'linux/amd64',
        'machine': 'Advanced Micro Devices X86-64',
        'interpreter': '/lib64/ld-linux-x86-64.so.2',
        'image': 'quay.io/pypa/manylinux2014_x86_64@sha256:f6a6f153c9cf45470507ebbc27013e5db14ce21331b62fd2c540561f25e5f0a5',
        'nextest_checksum': 'NEXT_X86_64_SHA256',
    },
    'aarch64': {
        'target': 'aarch64-unknown-linux-gnu',
        'platform': 'linux/arm64',
        'machine': 'AArch64',
        'interpreter': '/lib/ld-linux-aarch64.so.1',
        'image': 'quay.io/pypa/manylinux2014_aarch64@sha256:fea7d0d1d7be3e1390df8a2b446fcd8c2a5af987fe3e10bdde0d898ba65511e1',
        'nextest_checksum': 'NEXT_AARCH64_SHA256',
    },
}
