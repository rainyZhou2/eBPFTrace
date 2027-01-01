#!/bin/bash
# Run from a fresh, private workspace. No changes to apt state or installed files.
set -euo pipefail
umask 077
mkdir fio-src
cd fio-src
export HOME=$PWD TMPDIR=$PWD
base=https://archive.ubuntu.com/ubuntu
fetch() {
    curl --proto '=https' --proto-redir '=https' -fsSL --retry 1 --max-time 100 --connect-timeout 10 "$base/$1" -o "$2"
}
fetch dists/jammy/InRelease InRelease
gpgv --keyring /usr/share/keyrings/ubuntu-archive-keyring.gpg InRelease
index=universe/source/Sources.xz
digest=$(awk -v f="$index" 'length($1)==64 && $3==f {print $1}' InRelease)
[[ $digest =~ ^[a-f0-9]{64}$ ]]
fetch "dists/jammy/$index" Sources.xz
echo "$digest  Sources.xz" | sha256sum -c -
xzcat Sources.xz | awk -v RS='' '/^Package: fio\n/ {print}' >package.txt
origin=$(awk '$1=="Directory:" {print $2}' package.txt)
read -r sum file < <(awk 'length($1)==64 && $3 ~ /orig.tar./ {print $1, $3}' package.txt)
[[ $origin == pool/universe/f/fio && $sum =~ ^[a-f0-9]{64}$ && $file =~ ^fio_[0-9.]+.orig.tar.(gz|bz2|xz)$ ]]
echo "$origin/$file $sum"
fetch "$origin/$file" "$file"
echo "$sum  $file" | sha256sum -c -
mkdir src
tar xf "$file" -C src --strip-components=1
cd src
./configure --disable-native
make -j3 fio
./fio --version
sha256sum fio
