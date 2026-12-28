# Many deliver at once, each through a link to a temporary file, which only one
# can make for a name.
set -eu
mkdir tmp new
deliver() {
	for i in $(seq 40); do
		echo "$1 $i" > "tmp/$1.$i"
		ln "tmp/$1.$i" "new/$1.$i"
		test "$(stat -c %h "new/$1.$i")" = 2
		if ln "tmp/$1.$i" "new/taken.$i" 2> /dev/null; then echo "$1" >> "won.$1"; fi
		rm "tmp/$1.$i"
	done
}
workers=
for w in 1 2 3 4 5 6; do deliver $w & workers="$workers $!"; done
for w in $workers; do wait "$w"; done
test "$(ls new | wc -l)" = 280
test "$(cat won.* | wc -l)" = 40
test "$(find new -type f -links 2 | wc -l)" = 80
test "$(find new -type f -links 1 | wc -l)" = 200
rmdir tmp
for i in $(seq 40); do test "$(cat "new/$(cut -d' ' -f1 "new/taken.$i").$i")" = "$(cat "new/taken.$i")"; done
