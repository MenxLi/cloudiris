
Assume we use CUDA 12.6, 

```sh

# pip uninstall torch-tensorrt tensorrt -y
# only up to torch_tensorrt 2.8.0 support cuda 12.6...
# which requires up to torch 2.8.x
pip install pip install torch==2.8.0 torchvision==0.23.0 torchaudio==2.8.0 --index-url https://download.pytorch.org/whl/cu126
pip install torch-tensorrt==2.8.0 tensorrt --extra-index-url https://download.pytorch.org/whl/cu126
pip install -U nvidia-modelopt[all]

# see:
# https://github.com/pytorch/tensorrt/releases
# https://pytorch.org/get-started/previous-versions/

```