"""Convert tempo-cnn's fcn model (tempocnn/models/fcn.h5) to ONNX and check the result.

Run once on a developer machine, in a venv with tempocnn 0.0.8, tf2onnx and onnxruntime:

    python convert_tempocnn_fcn.py tempocnn-fcn.onnx

The ONNX graph takes float32 input of shape (N, 40, 256, 1): N windows of 40 mel bands by
256 frames, already divided by the maximum. It outputs (N, 256) softmax values; class i is
30 + i BPM.
"""

import sys

import numpy as np
import onnxruntime as ort
import tensorflow as tf
import tf2onnx
from tempocnn.classifier import TempoClassifier


def main(out_path: str) -> None:
    model = TempoClassifier("fcn").model
    spec = (tf.TensorSpec((None, 40, 256, 1), tf.float32, name="mel_windows"),)

    @tf.function(input_signature=spec)
    def predict(x):
        return {"tempo_softmax": model(x, training=False)}

    tf2onnx.convert.from_function(predict, input_signature=spec, opset=13, output_path=out_path)

    rng = np.random.default_rng(0)
    x = rng.random((7, 40, 256, 1), dtype=np.float32)
    want = model.predict(x, verbose=0)
    got = ort.InferenceSession(out_path).run(None, {"mel_windows": x})[0]
    print("max abs difference against Keras:", float(np.max(np.abs(want - got))))


if __name__ == "__main__":
    main(sys.argv[1])
