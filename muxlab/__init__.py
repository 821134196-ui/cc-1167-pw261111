"""muxlab — 单连接高多路复用 vs 分级连接池的对照实验。

模块划分：
- protocol:  TCP 长度前缀分帧协议
- server:    可注入迟到响应、乱序片段、协议错误的本地后端
- client:    MuxConnection / 连接池 / 取消与重试边界
- metrics:   指标聚合
- experiments: 场景定义与正确性断言
- report:    Markdown / SVG 报告
"""

__version__ = "1.0.0"
