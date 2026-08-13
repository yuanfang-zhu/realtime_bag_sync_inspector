# 实时 Bag 时间对齐检查器

监控目录2中的新 `.bag`，文件稳定后直接分析时间对齐结果。点击“开始实时监控”后，程序会在 `/mnt/data/kuavo/kuavo_5w_sync_bags_passed` 下自动创建一个时间戳命名的本次合格输出目录，合格 bag 会按相对路径自动保存进去；不合格 bag 会留在页面结果中。点击“停止”后会自动生成本次采集 JSON 报告。

## 分析规则

1. `/cam_h/color/image_raw/compressed` 为主时间轴。
2. 按主时间轴 `header.stamp` 删除开头 2 秒，并删除尾部 10 帧。
3. 每 3 帧选 1 个采样点，将约 30 Hz 降为约 10 Hz。
4. 所有对齐时间均来自消息内部的 `header.stamp`，不使用 bag record timestamp。`/tf` 只接受完整的左右臂 waist-to-arm TF 链，每条完整链用链内时间戳中位数代表；链不完整或链内跨度达到 5 ms 时判为不可用。
5. 忽略 Topic 与 `/mnt/data/kuavo/bag_time_alignment_inspector/check_bash.py` 一致：`/tf_static`、`/humanoid_wheel/eePoses`、`/manus/left/finger_curl`、`/manus/right/finger_curl`、`/cam_h/depth/camera_info`、`/cam_h/depth/image_raw/compressedDepth`、`/cam_h/depth/metadata`、`/sensors_data_raw`。
6. 以下 Topic 为固定必检项，不能缺失：`/cam_h/color/camera_info`、`/cam_h/color/metadata`、`/cam_l/color/camera_info`、`/cam_l/color/image_raw/compressed`、`/cam_r/color/camera_info`、`/cam_r/color/image_raw/compressed`、`/dexhand/command`、`/dexhand/state`、`/dexhand/touch_state`、`/joint_cmd`、`/kuavo_arm_traj`、`/tf`。
7. 已选 Topic 或固定必检 Topic 如果没有有效的 `header.stamp`、Header 不完整或反序列化失败，会明确标记并判为不合格。
8. 默认时间阈值为 `40 ms`。对所有参与判定的 Topic 累计统计 `delay > threshold` 的采样点：一条 episode 的累计时间坏点少于 `5` 个（即 `0–4` 个）时允许通过，达到 `5` 个时判为不合格。Topic 缺失、无消息、Header 不完整、TF 链异常、主时间轴不可用或分析失败仍直接判为不合格，不受坏点容忍规则影响。

## 运行

```bash
cd /mnt/data/kuavo/realtime_bag_sync_inspector
/home/user02/miniconda3/envs/openpi/bin/python app.py
```

浏览器访问 `http://192.168.110.11:8766`。如果只需要固定参数、开始/停止按钮和合格数量，访问极简页面 `http://192.168.110.11:8766/simple.html`。

默认目录2为 `/mnt/data/kuavo/kuavo_5w_sync_bags`。合格输出根目录固定为 `/mnt/data/kuavo/kuavo_5w_sync_bags_passed`，用户不能在页面修改。点击“开始实时监控”后，会自动创建类似 `/mnt/data/kuavo/kuavo_5w_sync_bags_passed/20260730_171530` 的本次输出目录。默认会把启动时已经存在的 bag 作为基线，只处理之后新增或继续变化的 bag；勾选“处理已有bag”可把目录2中已有 bag 也纳入本次采集。

程序会按扫描间隔递归查找目录2下的 `*.bag`，检测到新 bag 或文件大小/修改时间变化后，等待稳定时间，再分析这个 bag。页面会展示已发现、等待稳定、已分析、已合格、不合格和已保存数量。

未手动选择 Topic 时，程序会用首个被分析 bag 的 Topic 列表作为默认检查项，并应用上述固定排除项和固定必检项；后续 bag 都按这套 Topic 检查。页面中的固定必检 Topic 会标为“必检”，即使使用者手动调整 Topic，也仍会参与判定。

点击“停止”后，当前处理中的 bag 会先结束，然后在 `realtime_bag_sync_inspector/alignment_reports/` 下写出 `alignment_report_YYYYMMDD_HHMMSS.json`。报告结构参考 `/mnt/data/kuavo/bag_time_alignment_inspector/alignment_reports`，包含 metadata、summary、issue_type_statistics、failed_topic_statistics 和 bags。
