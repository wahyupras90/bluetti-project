#!/bin/bash
# kirim_data.sh — kirim data baterai ke branch "data" di GitHub (repo publik: tanpa jam pemakaian)
#   bash ~/kirim_data.sh          kirim sekarang
#   bash ~/kirim_data.sh pasang   kirim sekarang + jadwalkan tiap hari 00:10
set -e
D="$HOME/bluetti-data"
export GIT_SSH_COMMAND="ssh -o BatchMode=yes -o ConnectTimeout=20"

if [ ! -d "$D/.git" ]; then
    git clone -q --single-branch -b data "$(git -C "$HOME" remote get-url origin)" "$D"
fi
cd "$D"
git fetch -q origin data
git reset -q --hard FETCH_HEAD

for f in bluetti_degradation.csv bluetti_last_calibration.txt bluetti_calibration_start.txt; do
    if [ -f "$HOME/$f" ]; then cp "$HOME/$f" .; fi
done
# Jumlah tiap rule per hari (untuk melihat hidup-mati berulang), tanpa jam
if [ -f "$HOME/bluetti_log.txt" ]; then
    { echo "tanggal,rule,jumlah"
      sed -nE 's/^\[([0-9]{4}-[0-9]{2}-[0-9]{2}) [0-9:]+\] (A[0-9][a-z]?) .*/\1,\2/p' "$HOME/bluetti_log.txt" | sort | uniq -c | awk '{print $2","$1}'
    } > rule_harian.csv
fi

git add -A
if git diff --cached --quiet; then
    echo "Tidak ada data baru"
else
    git -c user.name=bluetti-pi -c user.email=bluetti-pi@localhost commit -qm "data $(date +%F)"
    git push -q origin HEAD:data
    echo "Terkirim: $(date '+%F %H:%M')"
fi

if [ "$1" = "pasang" ]; then
    lama=$(crontab -l 2>/dev/null || true)
    if echo "$lama" | grep -q kirim_data.sh; then
        echo "Jadwal sudah ada"
    else
        echo "$lama" > "$HOME/crontab.lama"
        { if [ -n "$lama" ]; then echo "$lama"; fi; echo "10 0 * * * /bin/bash \$HOME/kirim_data.sh >> /tmp/kirim_data.log 2>&1"; } | crontab -
        echo "Jadwal terpasang: tiap hari 00:10"
    fi
fi
