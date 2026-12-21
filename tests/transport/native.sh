set -eu
python3 -c 'import os,sys; load=os.getloadavg()[0]; limit=os.cpu_count()*1.5; print(f"native admission: {load:.2f} + 2 <= {limit:.2f}", flush=True); sys.exit(0 if load+2<=limit else 75)'
target_dir="$PWD/target/native-transport"
cargo build --offline --locked -j1 -p rustix --target-dir "$target_dir" --message-format=json > "$target_dir.build.json"
rustix_path=$(python3 -c 'import json,sys; print(next(f for line in open(sys.argv[1]) for p in [json.loads(line)] if p.get("target",{}).get("name")=="rustix" for f in p["filenames"] if f.endswith(".rlib")))' "$target_dir.build.json")
libc_path=$(python3 -c 'import json,sys; print(next(f for line in open(sys.argv[1]) for p in [json.loads(line)] if p.get("target",{}).get("name")=="libc" for f in p["filenames"] if f.endswith(".rlib")))' "$target_dir.build.json")
rustc --extern "libc=$libc_path" --edition=2024 --test tests/transport/native.rs --extern "rustix=$rustix_path" -L "dependency=$target_dir/debug/deps" -o "$target_dir/check"
"$target_dir/check" --test-threads=1
