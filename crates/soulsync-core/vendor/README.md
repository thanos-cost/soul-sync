# Vendored native sources

The desktop app's key analyzer builds from these tarballs. `build.rs` checks each one against the sha256 in `native/vendored.rs` and stops the build on a mismatch. A clean build needs cmake and the Xcode command line tools, and no network.

| Tarball | Upstream | License |
|---|---|---|
| `libkeyfinder-2.2.8.tar.gz` | tag 2.2.8 of github.com/mixxxdj/libkeyfinder | GPL-3.0-or-later, `LICENSE` in the tarball |
| `fftw-3.3.10.tar.gz` | fftw.org | GPL-2.0-or-later, `COPYING` in the tarball |

ADR 0002 records why the app includes GPL code. ADR 0006 records that the repo is public under AGPL-3.0-only, which meets the terms of these libraries.

To replace a tarball, update its file name and sha256 in `native/vendored.rs`.

## BPM model

`tempocnn-fcn.onnx` is the fcn model of Hendrik Schreiber's tempo-cnn, `tempocnn/models/fcn.h5` in the tempocnn 0.0.8 package on PyPI, converted to ONNX by `convert_tempocnn_fcn.py`. Its code and trained weights are AGPL-3.0, covered by ADR 0002. `src/analysis/tempo.rs` compiles it into the app with `include_bytes!`. sha256: `18d06996f277d78b642e5d2a04a7014e1fa9a52535d7d899a68fd303463005f2`.

The conversion needs Python 3.11 with tempocnn 0.0.8, tensorflow 2.17.0, tf2onnx 1.17.0, onnx 1.17.0, onnxruntime 1.20.1, numpy 1.26.4, ml-dtypes 0.4.1 and protobuf 4.25.9. It prints the largest difference between the ONNX and Keras outputs on random input; the committed file gave 3.6e-7. A new file needs a new `BPM_ANALYZER_ID` and a rerun of the accuracy gate in `examples/tempo_gate.rs`.
