# 实时 Bag 同步与时间对齐检查器

监控远端目录中的新 `.bag`，文件稳定后通过与 `sync_raw_bags_web.py` 相同的 SSH + rsync 方法传输到目录2，随后分析全部 Topic。合格 bag 可在页面中点击按钮保存到目录3。

## 分析规则

1. `/cam_h/color/image_raw/compressed` 为主时间轴。
2. 主时间轴首尾各删除 10 帧。
3. 每 3 帧选 1 个采样点，将约 30 Hz 降为约 10 Hz。
4. 除 `/tf_static` 外，bag 内每个 Topic 都对每个主时间轴采样点寻找最近的消息；`/tf_static` 仅展示为“已忽略”，不参与合格判定。
5. 任意 Topic 的任意采样点时间差大于阈值，整个 bag 判为不合格。

## 运行

```bash
cd /mnt/data/kuavo/realtime_bag_sync_inspector
/home/user02/miniconda3/envs/openpi/bin/python app.py
```

浏览器访问 `http://192.168.110.11:8766`。

默认只监控启动后新增或继续变化的 bag。勾选“处理已有bag”可对目录1中已有文件进行传输和分析。

默认目录2为 `/mnt/data/kuavo/raw_bags`，目录3为 `/mnt/data/kuavo/tmp`。
三个目录均支持查看当前路径的父目录和直接子目录。目录2不存在时会在传输前自动创建；目录3不存在时会在保存合格 bag 时自动创建。

修改阈值后，点击“应用当前阈值并重新分析全部结果”，程序会重新读取目录2中的已分析 bag，更新每个 Topic 的坏点数、状态以及整个 bag 的合格状态。该阈值也会应用于之后新传入的 bag。

分析出首个 bag 后，页面会用独立 checkbox 列出 Topic，默认全部勾选；可以逐个取消，并通过重新分析按钮应用。未选择的 Topic 仍展示但不参与合格判定，不合格 Topic 排在表格最上方。合格和不合格 bag 均可单独保存到目录3，也可以点击“保存所有合格 bag”批量保存所有尚未保存的合格结果。
