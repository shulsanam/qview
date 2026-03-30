{ openssl
, rerun
, rustToolchain
# pkgsets
, specter
}:
specter.pkgs.qview.overrideAttrs(old: {
  nativeBuildInputs = old.nativeBuildInputs ++ [ rustToolchain ];
  buildInputs = old.buildInputs ++ [ rerun ];
    shellHook = ''
    export PS1="(qview shell) $PS1"

    # rerun
    export PATH="${rerun}/bin/:$PATH";

    # errata
    alias qview="PATH=$PATH LD_LIBRARY_PATH=$LD_LIBRARY_PATH sudo -E cargo run -r --bin qview"
    export QVIEW_ROOT=$(git rev-parse --show-toplevel)/qview;
    export QVIEW_DATA_ROOT=$QVIEW_ROOT/data;
    echo   QVIEW_DATA_ROOT=$QVIEW_DATA_ROOT;

    export RUST_SRC_PATH=${rustToolchain}/lib/rustlib/src/rust/library
  '';
})
