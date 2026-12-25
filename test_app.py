#!/usr/bin/env python3
"""
novel-dedup v1.6.0 单元与 HTTP 接口回归测试套件 (test_app.py)

覆盖范围：
1. 按相似度降序（默认）/ 升序排序（单元级与 HTTP GET /api/scan/results 接口级）；
2. 相似度相同时的 5 级确定性 Tie-Breaker（随机打乱输入顺序 25 次均严格一致，零抖动）；
3. 空书库/空结果集、min_similarity 边界值、group_type / q 候选预过滤及非法参数 400 校验；
4. 无新参数时的向后兼容性（返回结构与默认排序行为不变）；
5. 空闲内存减负机制：冷启动按需延迟加载、空闲 TTL 超时经 /api/health 自动卸载、POST /api/cache/release 强制卸载、透明重载及运行期保护；
6. 纯本地离线简繁通配查重：简繁完全重复与跨简繁新旧包含识别、港台异体字与引号幂等归一化、原文件与原简繁预览零修改保护、简繁跨字形搜索、开关切换与 SQLite 断点库防混用保护、空闲字典缓存释放。
"""

from __future__ import annotations

import hashlib
import json
import random
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import app


def _make_dummy_group(
    gid: int,
    group_type: str,
    max_sim: float,
    removable_bytes: int,
    max_chars: int,
    keep_path: str,
    extra_files: int = 1,
) -> app.DuplicateGroup:
    files = [
        app.GroupFileView(
            rel_path=keep_path,
            filename=keep_path.rsplit("/", 1)[-1],
            size_bytes=max_chars * 3,
            mtime_str="2026-12-17 10:00",
            encoding="UTF-8",
            has_decode_error=False,
            effective_chars=max_chars,
            exact_hash_short="aabbccddeeff",
            is_recommended_keep=True,
            relation_type="keep",
            relation_label="推荐保留",
            similarity=1.0,
            containment=1.0,
            char_diff=0,
            head_preview=f"开头摘要 {keep_path}",
            tail_preview=f"结尾摘要 {keep_path}",
        )
    ]
    for i in range(extra_files):
        dup_path = f"{keep_path}_dup_{i}.txt"
        files.append(
            app.GroupFileView(
                rel_path=dup_path,
                filename=dup_path.rsplit("/", 1)[-1],
                size_bytes=removable_bytes // max(1, extra_files),
                mtime_str="2026-12-17 10:00",
                encoding="UTF-8",
                has_decode_error=False,
                effective_chars=int(max_chars * max_sim),
                exact_hash_short="112233445566",
                is_recommended_keep=False,
                relation_type="exact" if group_type == "exact" else "similar",
                relation_label="重复项",
                similarity=max_sim,
                containment=max_sim,
                char_diff=int(max_chars * max_sim) - max_chars,
                head_preview=f"开头摘要 {dup_path}",
                tail_preview=f"结尾摘要 {dup_path}",
            )
        )
    return app.DuplicateGroup(
        group_id=gid,
        group_type=group_type,
        group_type_label="完全重复组" if group_type == "exact" else "高相似/包含组",
        keep_rel_path=keep_path,
        max_effective_chars=max_chars,
        removable_count=extra_files,
        removable_bytes=removable_bytes,
        max_similarity=max_sim,
        files=files,
    )


class TestSimilaritySortingAndTieBreaker(unittest.TestCase):
    def test_sort_by_similarity_desc_and_asc(self) -> None:
        g_low = _make_dummy_group(1, "similar", 0.7850, 90000, 30000, "c_low.txt")
        g_mid = _make_dummy_group(2, "similar", 0.9120, 10000, 10000, "b_mid.txt")
        g_high = _make_dummy_group(3, "similar", 0.9840, 20000, 15000, "d_high.txt")
        g_exact = _make_dummy_group(4, "exact", 1.0000, 5000, 5000, "a_exact.txt")

        # 默认 order="desc"：高相似度在前
        desc_res = app.NovelDedupService.sort_duplicate_groups(
            [g_mid, g_low, g_exact, g_high], sort_by="similarity"
        )
        self.assertEqual(
            [g.keep_rel_path for g in desc_res],
            ["a_exact.txt", "d_high.txt", "b_mid.txt", "c_low.txt"],
        )

        # order="asc"：低相似度在前
        asc_res = app.NovelDedupService.sort_duplicate_groups(
            [g_mid, g_low, g_exact, g_high], sort_by="similarity", order="asc"
        )
        self.assertEqual(
            [g.keep_rel_path for g in asc_res],
            ["c_low.txt", "b_mid.txt", "d_high.txt", "a_exact.txt"],
        )

    def test_similarity_tie_breaker_determinism_no_jitter(self) -> None:
        """测试相似度完全相同时，5 级确定性 tie-breaker 在任意打乱顺序下均输出唯一固定顺序。"""
        # 全部 max_similarity = 0.9500（另外放两个 1.0000 测试 exact vs similar 同分优先级）
        g1_exact = _make_dummy_group(1, "exact", 1.0, 1000, 500, "z.txt", extra_files=1)
        g2_sim_100 = _make_dummy_group(2, "similar", 1.0, 99999, 80000, "a.txt", extra_files=3)

        # 同为 similar 且 max_similarity = 0.90：
        # t1 vs t2: removable_bytes 更大者优先 (5000 > 3000)
        t1 = _make_dummy_group(3, "similar", 0.90, 5000, 1000, "m.txt", extra_files=1)
        # t2 vs t3: removable_bytes 相同(3000)，max_effective_chars 更大者优先 (2000 > 1000)
        t2 = _make_dummy_group(4, "similar", 0.90, 3000, 2000, "n.txt", extra_files=1)
        # t3 vs t4: bytes/chars 均相同，文件数更多者优先 (extra_files 2 > 1)
        t3 = _make_dummy_group(5, "similar", 0.90, 3000, 1000, "p.txt", extra_files=2)
        # t4 vs t5: 前 4 项全同，按 keep_rel_path 字典序升序 ("alpha.txt" < "beta.txt")
        t4 = _make_dummy_group(6, "similar", 0.90, 3000, 1000, "alpha.txt", extra_files=1)
        t5 = _make_dummy_group(7, "similar", 0.90, 3000, 1000, "beta.txt", extra_files=1)

        expected = [
            "z.txt",      # 1.0 + exact 优先于 1.0 + similar
            "a.txt",      # 1.0 + similar
            "m.txt",      # 0.90 + bytes=5000
            "n.txt",      # 0.90 + bytes=3000, chars=2000
            "p.txt",      # 0.90 + bytes=3000, chars=1000, extra=2
            "alpha.txt",  # 0.90 + path "alpha.txt"
            "beta.txt",   # 0.90 + path "beta.txt"
        ]

        rng = random.Random(20261217)
        pool = [g1_exact, g2_sim_100, t1, t2, t3, t4, t5]
        for _ in range(25):
            shuffled = pool[:]
            rng.shuffle(shuffled)
            out = app.NovelDedupService.sort_duplicate_groups(
                shuffled, sort_by="similarity", order="desc"
            )
            self.assertEqual([g.keep_rel_path for g in out], expected)


class TestAPISortingCompatibilityAndIdleMemory(unittest.TestCase):
    def test_empty_boundary_filters_and_backward_compatibility(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scan_dir = root / "novels"
            quar_dir = root / "quarantine"
            scan_dir.mkdir()
            quar_dir.mkdir()

            svc = app.NovelDedupService(
                scan_dir=scan_dir, quarantine_dir=quar_dir, idle_cache_ttl_sec=1
            )
            srv = app.create_http_server("127.0.0.1", 0, svc)
            port = srv.server_address[1]
            threading.Thread(target=srv.serve_forever, daemon=True).start()

            try:
                # 1. 空目录边界：0 组结果按相似度排序不报错
                svc.run_scan_sync()
                empty_res = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/scan/results?sort_by=similarity"
                    ).read()
                )
                self.assertEqual(empty_res["groups"], [])

                # 2. 写入 1 组完全重复 (sim=1.0，体积较小) + 2 组不同包含度的高相似组 (体积较大)
                exact_txt = "第一章 剑气长安\n" + ("长安城头月如钩，白衣剑客踏歌行，一剑霜寒十四州。" * 12)
                (scan_dir / "exact_a.txt").write_text(exact_txt, encoding="utf-8")
                (scan_dir / "exact_b(1).txt").write_text(exact_txt, encoding="utf-8")

                # 高相似组 A（包含度 ~100%，体积很大）
                part_a = "".join(f"第{i}章 星辰大海\n深空探索舰队穿过第{i}星门抵达未知星系核心。\n" for i in range(1, 20))
                full_a = part_a + "".join(f"第{i}章 终焉纪元\n舰队发现太古遗迹第{i}号矩阵。\n" for i in range(20, 45))
                (scan_dir / "sim_high_old.txt").write_text(part_a, encoding="utf-8")
                (scan_dir / "sim_high_full.txt").write_text(full_a, encoding="utf-8")

                # 高相似组 B（约 82% 重合 + 18% 独立改动，相似度低于组 A）
                shared_b = "".join(f"第{i}章 江南烟雨\n乌篷船摇过第{i}座石桥，茶楼里响起评弹弦音。\n" for i in range(1, 18))
                diff_b1 = "番外 旧梦\n" + ("完全不同的独立结局描写，塞北风雪万里孤城落日圆。" * 6)
                diff_b2 = "后记 新篇\n" + ("另一段截然不同的岭南盛夏荔枝红遍山岗游记章节。" * 30)
                (scan_dir / "sim_mid_draft.txt").write_text(shared_b + diff_b1, encoding="utf-8")
                (scan_dir / "sim_mid_final.txt").write_text(shared_b + diff_b2, encoding="utf-8")

                svc.run_scan_sync(resume=False)

                # 3. 向后兼容测试：无参调用 GET /api/scan/results
                legacy_res = json.loads(
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/api/scan/results").read()
                )
                self.assertIn("status", legacy_res)
                self.assertIn("groups", legacy_res)
                self.assertEqual(len(legacy_res["groups"]), 3)
                # 默认排序第一组必为 exact
                self.assertEqual(legacy_res["groups"][0]["group_type"], "exact")

                # 4. 按相似度降序与升序 HTTP 接口测试
                sim_desc = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/scan/results?sort_by=similarity&order=desc"
                    ).read()
                )["groups"]
                sims_desc = [g["max_similarity"] for g in sim_desc]
                self.assertEqual(sims_desc, sorted(sims_desc, reverse=True))
                self.assertGreater(sims_desc[0], sims_desc[-1])

                sim_asc = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/scan/results?sort_by=similarity&order=asc"
                    ).read()
                )["groups"]
                sims_asc = [g["max_similarity"] for g in sim_asc]
                self.assertEqual(sims_asc, sorted(sims_asc))

                # 5. min_similarity 与 q 候选集预过滤测试
                only_100 = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/scan/results?sort_by=similarity&min_similarity=0.999"
                    ).read()
                )["groups"]
                self.assertTrue(all(g["max_similarity"] >= 0.999 for g in only_100))

                kw_filtered = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/scan/results?sort_by=similarity&"
                        + urllib.parse.urlencode({"q": "江南烟雨"})
                    ).read()
                )["groups"]
                self.assertEqual(len(kw_filtered), 1)
                self.assertEqual(kw_filtered[0]["keep_rel_path"], "sim_mid_final.txt")

                # 6. 非法参数返回 400 Bad Request 校验
                for bad_qs in ("sort_by=unknown", "order=sideways", "min_similarity=1.5", "group_type=video"):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(
                            f"http://127.0.0.1:{port}/api/scan/results?{bad_qs}"
                        )
                    self.assertEqual(ctx.exception.code, 400)

                # 7. 冷启动延迟加载与空闲内存自动卸载 / 透明重载测试
                svc_cold = app.NovelDedupService(
                    scan_dir=scan_dir, quarantine_dir=quar_dir, idle_cache_ttl_sec=1
                )
                # 冷启动后未请求 results 前，分组快照不驻留 RAM，但 summary 统计完整可用
                self.assertFalse(svc_cold.is_groups_cached_in_ram())
                self.assertEqual(svc_cold.get_status()["summary"]["total_groups"], 3)

                # 首次查询按需透明加载
                cold_groups = svc_cold.get_results(sort_by="similarity")["groups"]
                self.assertEqual(len(cold_groups), 3)
                self.assertTrue(svc_cold.is_groups_cached_in_ram())

                # 等待超过 idle_cache_ttl_sec (1s) 后触发空闲检查（与容器 /api/health 行为一致）
                time.sleep(1.15)
                self.assertTrue(svc_cold.maybe_evict_idle_cache(force=False))
                self.assertFalse(svc_cold.is_groups_cached_in_ram())

                # 卸载后再次查询，依然透明无损恢复全部结果
                reloaded_groups = svc_cold.get_results(sort_by="similarity")["groups"]
                self.assertEqual(len(reloaded_groups), 3)
                self.assertTrue(svc_cold.is_groups_cached_in_ram())

                # 测试 HTTP POST /api/cache/release 手动释放接口
                rel_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/cache/release",
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                rel_resp = json.loads(urllib.request.urlopen(rel_req).read())
                self.assertTrue(rel_resp["evicted"])
                self.assertFalse(rel_resp["groups_cached_in_ram"])
            finally:
                srv.shutdown()
                srv.server_close()


class TestTraditionalSimplifiedDeduplication(unittest.TestCase):
    def test_normalize_trad_to_simp_idempotence_and_idle_release(self) -> None:
        trad_sample = (
            "「凡人修仙傳」『青元劍訣』：後山裏的高臺之上，臺灣劍客發覺乾坤變化，"
            "著實瞭然於胸，羣峯雲湧，衆人衞道，一綫生機！"
        )
        expected_simp = (
            "“凡人修仙传”‘青元剑诀’：后山里的高台之上，台湾剑客发觉干坤变化，"
            "着实了然于胸，群峰云涌，众人卫道，一线生机！"
        )
        norm1 = app.normalize_trad_to_simp(trad_sample)
        self.assertEqual(norm1, expected_simp)
        # 验证对称幂等性：简体（含“乾坤”等一简对多繁词）归一化后与繁体落入完全一致的不动点
        simp_with_poly = "“凡人修仙传”‘青元剑诀’：后山里的高台之上，台湾剑客发觉乾坤变化，着实了然于胸，群峰云涌，众人卫道，一线生机！"
        self.assertEqual(app.normalize_trad_to_simp(simp_with_poly), norm1)
        self.assertEqual(app.normalize_trad_to_simp(norm1), norm1)
        self.assertIsNotNone(app._T2S_TABLE)

        # 验证空闲内存回收时自动卸载繁简字典缓存，避免常驻内存
        app.release_idle_memory()
        self.assertIsNone(app._T2S_TABLE)
        # 再次调用时按需透明懒加载恢复
        self.assertEqual(app.normalize_trad_to_simp("萬劍歸宗"), "万剑归宗")
        self.assertIsNotNone(app._T2S_TABLE)

    def test_trad_simp_exact_and_containment_dedup_without_modifying_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scan_dir = root / "novels"
            quar_dir = root / "quarantine"
            (scan_dir / "内地精校").mkdir(parents=True)
            (scan_dir / "港台藏书").mkdir(parents=True)
            (scan_dir / "连载与全本").mkdir(parents=True)
            quar_dir.mkdir()

            # 1. 简繁完全重复组（含港台异体字 裏/後/臺/劍/發/乾/著/瞭 与 「」『』 引号差异）
            simp_exact = (
                "第一章 青元剑诀\n"
                + (
                    "“韩立走进后山里的石室，站在高台之上打开『青元剑诀』，发觉乾坤灵气盘旋，着实了然于胸。”\n"
                    * 8
                )
            )
            trad_exact = (
                "第一章 青元劍訣\n"
                + (
                    "「韓立走進後山裏的石室，站在高臺之上打開『青元劍訣』，發覺乾坤靈氣盤旋，著實瞭然於胸。」\n"
                    * 8
                )
            )
            f_simp = scan_dir / "内地精校" / "凡人修仙传.txt"
            f_trad = scan_dir / "港台藏书" / "凡人修仙傳_繁體版.txt"
            f_simp.write_text(simp_exact, encoding="utf-8")
            f_trad.write_text(trad_exact, encoding="utf-8")

            # 2. 跨简繁新旧版包含组（繁体前 15 章旧版 vs 简体 35 章完结全本）
            trad_early_chapters = "".join(
                f"第{i}章 驪珠洞天\n少年陳平安走過第{i}座廊橋，泥瓶巷裏春風吹過老槐樹，劍氣長城萬里雲煙。\n"
                for i in range(1, 16)
            )
            simp_early_chapters = "".join(
                f"第{i}章 骊珠洞天\n少年陈平安走过第{i}座廊桥，泥瓶巷里春风吹过老槐树，剑气长城万里云烟。\n"
                for i in range(1, 16)
            )
            simp_full_novel = simp_early_chapters + "".join(
                f"第{i}章 浩然天下\n陈平安背剑远游第{i}州山水渡口，夜宿破庙听雨声落满江湖路。\n"
                for i in range(16, 36)
            )
            f_old_trad = scan_dir / "连载与全本" / "劍來（連載前十五章）.txt"
            f_new_simp = scan_dir / "连载与全本" / "剑来【完结全本】.txt"
            f_old_trad.write_text(trad_early_chapters, encoding="utf-8")
            f_new_simp.write_text(simp_full_novel, encoding="utf-8")

            # 记录扫描前所有原始小说文件的字节级 SHA-256
            all_files = [f_simp, f_trad, f_old_trad, f_new_simp]
            raw_hashes_before = {
                p: hashlib.sha256(p.read_bytes()).hexdigest() for p in all_files
            }

            svc = app.NovelDedupService(
                scan_dir=scan_dir, quarantine_dir=quar_dir, default_enable_t2s=True
            )
            st = svc.run_scan_sync()
            self.assertEqual(st["state"], "completed")
            self.assertTrue(st["params"]["enable_t2s"])
            # 扫描结束后空闲内存回收应已自动卸载 _T2S_TABLE
            self.assertIsNone(app._T2S_TABLE)

            # 验证原始小说文件字节 100% 未被改动
            for p in all_files:
                self.assertEqual(
                    hashlib.sha256(p.read_bytes()).hexdigest(),
                    raw_hashes_before[p],
                    f"原始小说文件被意外修改: {p}",
                )

            res = svc.get_results(sort_by="similarity", order="desc")
            groups = res["groups"]
            self.assertEqual(len(groups), 2)

            # 100% 正文一致组 与 100% 完全包含于推荐保留项的无损子集组，均应归入 "exact"（完全重复组）
            exact_grps = [g for g in groups if g["group_type"] == "exact"]
            self.assertEqual(len(exact_grps), 2)
            by_keep = {g["keep_rel_path"]: g for g in exact_grps}

            # 1) 核对简繁 100% 正文一致组的真实路径、原文件名及原始简繁摘要预览均无损保留
            eg = next(g for g in exact_grps if g["group_type_label"] == "完全重复组")
            self.assertEqual(eg["max_similarity"], 1.0)
            eg_by_path = {f["rel_path"]: f for f in eg["files"]}
            self.assertIn("内地精校/凡人修仙传.txt", eg_by_path)
            self.assertIn("港台藏书/凡人修仙傳_繁體版.txt", eg_by_path)
            self.assertIn("「韓立走進後山裏", eg_by_path["港台藏书/凡人修仙傳_繁體版.txt"]["head_preview"])
            self.assertIn("“韩立走进后山里", eg_by_path["内地精校/凡人修仙传.txt"]["head_preview"])

            # 核对双文件并排对比仍展示各自真实的简繁原文
            cmp_res = svc.get_file_comparison(
                "内地精校/凡人修仙传.txt", "港台藏书/凡人修仙傳_繁體版.txt"
            )
            self.assertIn("青元剑诀", cmp_res["left"]["head"])
            self.assertIn("青元劍訣", cmp_res["right"]["head"])

            # 2) 核对跨简繁 100% 包含子集组：自动合并入完全重复组（完全重复组（100%包含）），字数更多的简体全本被推荐保留
            sg = by_keep["连载与全本/剑来【完结全本】.txt"]
            self.assertEqual(sg["group_type"], "exact")
            self.assertEqual(sg["group_type_label"], "完全重复组（100%包含）")
            sg_by_path = {f["rel_path"]: f for f in sg["files"]}
            self.assertEqual(
                sg_by_path["连载与全本/劍來（連載前十五章）.txt"]["relation_type"],
                "contained",
            )
            self.assertEqual(
                sg_by_path["连载与全本/劍來（連載前十五章）.txt"]["containment"], 1.0
            )

            # 核对跨简繁关键字过滤：无论搜繁体“修仙傳”还是简体“修仙传”均能命中该组
            self.assertEqual(len(svc.get_results(query="修仙傳")["groups"]), 1)
            self.assertEqual(len(svc.get_results(query="修仙传")["groups"]), 1)

            # 核对安全隔离与无损还原保留原繁体文件名与原始字节内容
            q_out = svc.quarantine_files(["港台藏书/凡人修仙傳_繁體版.txt"])
            self.assertEqual(q_out["moved_count"], 1)
            self.assertFalse(f_trad.exists())
            moved_rec = q_out["records"][0]
            self.assertTrue(moved_rec["quarantine_rel_path"].endswith("凡人修仙傳_繁體版.txt"))
            svc.restore_quarantined_file(
                moved_rec["quarantine_rel_path"], moved_rec["src_rel_path"]
            )
            self.assertTrue(f_trad.exists())
            self.assertEqual(
                hashlib.sha256(f_trad.read_bytes()).hexdigest(),
                raw_hashes_before[f_trad],
            )

    def test_t2s_toggle_off_and_sqlite_cache_mode_switch_via_http(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scan_dir = root / "novels"
            quar_dir = root / "quarantine"
            scan_dir.mkdir()
            quar_dir.mkdir()

            (scan_dir / "笑傲江湖_简体.txt").write_text(
                "第一章 灭门\n" + ("林平之策马穿过福州城外的茶亭，长剑出鞘寒光闪烁。" * 10),
                encoding="utf-8",
            )
            (scan_dir / "笑傲江湖_繁體.txt").write_text(
                "第一章 滅門\n" + ("林平之策馬穿過福州城外的茶亭，長劍出鞘寒光閃爍。" * 10),
                encoding="utf-8",
            )

            svc = app.NovelDedupService(
                scan_dir=scan_dir, quarantine_dir=quar_dir, default_enable_t2s=False
            )
            srv = app.create_http_server("127.0.0.1", 0, svc)
            port = srv.server_address[1]
            threading.Thread(target=srv.serve_forever, daemon=True).start()

            def _post_json(path: str, body: dict) -> dict:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                return json.loads(urllib.request.urlopen(req).read())

            def _wait_done() -> dict:
                while True:
                    st_now = json.loads(
                        urllib.request.urlopen(f"http://127.0.0.1:{port}/api/scan/status").read()
                    )
                    if st_now["state"] != "running":
                        return st_now
                    time.sleep(0.02)

            try:
                cfg = json.loads(
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/api/config").read()
                )
                self.assertEqual(cfg["version"], "1.6.0")
                self.assertFalse(cfg["default_enable_t2s"])

                # 1. 关闭简繁通配 (enable_t2s=False) 时，简繁版本不合并为完全重复组
                _post_json("/api/scan/start", {"enable_t2s": False, "resume": False})
                st_off = _wait_done()
                self.assertFalse(st_off["params"]["enable_t2s"])
                res_off = json.loads(
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/api/scan/results").read()
                )
                self.assertEqual(len(res_off["groups"]), 0)

                # 2. 开启简繁通配 (enable_t2s=True)，即使前端传 resume=True，后端也应自动检测模式变更并重建 SQLite 指纹库，绝不混用旧指纹
                _post_json("/api/scan/start", {"enable_t2s": True, "resume": True})
                st_on = _wait_done()
                self.assertTrue(st_on["params"]["enable_t2s"])
                self.assertEqual(st_on["resumed_cached_files"], 0)
                self.assertEqual(st_on["newly_hashed_files"], 2)

                res_on = json.loads(
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/api/scan/results").read()
                )
                self.assertEqual(len(res_on["groups"]), 1)
                self.assertEqual(res_on["groups"][0]["group_type"], "exact")
            finally:
                srv.shutdown()
                srv.server_close()


class TestFullTxtDirectOpenCompareAnd100ContainedMerge(unittest.TestCase):
    def test_100_percent_contained_long_novel_merges_to_exact_while_partial_stays_similar(
        self,
    ) -> None:
        """
        验证：
        1. 超过 24 个 CDC 切块的长篇连载旧版（如前 55 章，100% 包含于 100 章全本，即使末尾不在 CDC 切分边界上）
           也能被准确识别为 containment=1.0 并自动归入 group_type="exact"（完全重复组（100%包含））；
        2. 存在部分独立差异内容的非 100% 包含版本（如 ~86% 包含度）仍保持在 group_type="similar"（高相似/包含组）；
        3. 若同组内既有 100% 包含子集，又有 86% 非完全包含草稿，整组仍保持 group_type="similar"，防止一键清理完全重复项时误移非 100% 覆盖文件。
        """
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scan_dir = root / "novels"
            quar_dir = root / "quarantine"
            scan_dir.mkdir()
            quar_dir.mkdir()

            # 组 1：长篇 100% 包含组（前 55 章 ~2600 字 > 40 个 CDC 切块，末尾故意不用高频切分字结尾测试边界复核）
            subset_55 = "".join(
                f"第{i}章 沧海横流\n秦牧踏过残老村外的司婆婆石桥，大墟夜幕降临百神齐鸣震动山岳第{i}重祭坛"
                + ("甲乙丙丁戊己庚辛壬癸乾坤坎离震巽艮兑\n" if i == 55 else "。\n")
                for i in range(1, 56)
            )
            full_100 = subset_55 + "".join(
                f"第{i}章 延康变法\n国师挥剑斩断天河云雾，灵毓秀与秦牧并肩走入太学院第{i}座道门。\n"
                for i in range(56, 101)
            )
            (scan_dir / "牧神记_前55章旧版.txt").write_text(subset_55, encoding="utf-8")
            (scan_dir / "牧神记_100章全本.txt").write_text(full_100, encoding="utf-8")

            # 组 2：混合组（含 1 个全本 + 1 个 100% 包含子集 + 1 个 ~85% 包含但自带独立番外的修改版）
            base_part = "".join(
                f"第{i}章 诡秘之主\n克莱恩在廷根市灰雾之上召开第{i}次塔罗聚会，愚者先生轻敲青铜长桌边缘。\n"
                for i in range(1, 22)
            )
            base_full = base_part + "".join(
                f"第{i}章 红祭司途\n贝克兰德大雾霾笼罩蒸汽列车站台，夏洛克侦探推开第{i}扇橡木门。\n"
                for i in range(22, 42)
            )
            partial_divergent = base_part + (
                "独立废案章节\n这是一段完全不在正式全本中的早期废案支线剧情，伦纳德独自前往南大陆古堡探险。\n" * 4
            )
            (scan_dir / "诡秘_前21章纯子集.txt").write_text(base_part, encoding="utf-8")
            (scan_dir / "诡秘_41章正式全本.txt").write_text(base_full, encoding="utf-8")
            (scan_dir / "诡秘_含独立废案版.txt").write_text(partial_divergent, encoding="utf-8")

            svc = app.NovelDedupService(scan_dir=scan_dir, quarantine_dir=quar_dir)
            svc.run_scan_sync()

            groups = svc.get_results()["groups"]
            self.assertEqual(len(groups), 2)
            by_keep = {g["keep_rel_path"]: g for g in groups}

            g_pure_sub = by_keep["牧神记_100章全本.txt"]
            self.assertEqual(g_pure_sub["group_type"], "exact")
            self.assertEqual(g_pure_sub["group_type_label"], "完全重复组（100%包含）")
            sub_file = next(
                f for f in g_pure_sub["files"] if f["rel_path"] == "牧神记_前55章旧版.txt"
            )
            self.assertEqual(sub_file["containment"], 1.0)
            self.assertIn("100% 完全包含于推荐项", sub_file["relation_label"])

            g_mixed = by_keep["诡秘_41章正式全本.txt"]
            self.assertEqual(g_mixed["group_type"], "similar")
            self.assertEqual(g_mixed["group_type_label"], "高相似/包含组")

    def test_direct_raw_txt_open_gb18030_and_full_txt_compare_http_api(self) -> None:
        """
        验证：
        1. GET /api/file/raw 默认将 GB18030/GBK 等小说在线转码为 UTF-8 纯文本供浏览器直接打开防乱码，且磁盘原文件字节零改动；
        2. GET /api/file/raw?download=1 原样输出原始 GB18030 字节流，越界路径返回 400；
        3. GET /api/compare/full 返回完整 TXT 正文（而非截断片段）、首处差异行号、短版末尾定位、章节对齐目录、分页续读及跨简繁全文搜索定位；
        4. GET /compare 独立标签页全文对比页面正常响应 200。
        """
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scan_dir = root / "novels"
            quar_dir = root / "quarantine"
            scan_dir.mkdir()
            quar_dir.mkdir()

            left_txt = "".join(
                f"第{i}章 紫禁之巅\n西门吹雪与叶孤城在紫禁城太和殿顶论剑第{i}式，月圆之夜剑气纵横三万里。\n"
                for i in range(1, 26)
            )
            # 右侧前 15 章为繁体且第 10 章有一句改动，15 章后截断，并以 GB18030 编码存储
            right_lines = []
            for i in range(1, 16):
                if i == 10:
                    right_lines.append(
                        f"第{i}章 紫禁之巔\n陸小鳳突然躍上屋脊攔住第{i}招，此處為右側獨有差異正文句子！\n"
                    )
                else:
                    right_lines.append(
                        f"第{i}章 紫禁之巔\n西門吹雪與葉孤城在紫禁城太和殿頂論劍第{i}式，月圓之夜劍氣縱橫三萬里。\n"
                    )
            right_txt = "".join(right_lines)

            f_left = scan_dir / "陆小凤传奇_全本.txt"
            f_right = scan_dir / "陸小鳳傳奇_GBK舊版.txt"
            f_left.write_text(left_txt, encoding="utf-8")
            gb_raw_bytes = right_txt.encode("gb18030")
            f_right.write_bytes(gb_raw_bytes)

            svc = app.NovelDedupService(scan_dir=scan_dir, quarantine_dir=quar_dir)
            srv = app.create_http_server("127.0.0.1", 0, svc)
            port = srv.server_address[1]
            threading.Thread(target=srv.serve_forever, daemon=True).start()

            try:
                # 1) 浏览器直开 GB18030 TXT：自动转为 UTF-8 inline 纯文本，无乱码
                q_raw = urllib.parse.urlencode({"path": "陸小鳳傳奇_GBK舊版.txt"})
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/api/file/raw?{q_raw}"
                ) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("text/plain; charset=utf-8", resp.headers.get("Content-Type", ""))
                    self.assertIn("inline;", resp.headers.get("Content-Disposition", ""))
                    body_utf8 = resp.read().decode("utf-8")
                    self.assertEqual(body_utf8, right_txt)

                # 下载模式：原样返回 GB18030 原始字节且原文件未被修改
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/api/file/raw?{q_raw}&download=1"
                ) as dl_resp:
                    self.assertIn("attachment;", dl_resp.headers.get("Content-Disposition", ""))
                    self.assertEqual(dl_resp.read(), gb_raw_bytes)
                self.assertEqual(f_right.read_bytes(), gb_raw_bytes)

                # 越界路径访问拦截
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/file/raw?path=../secret.txt"
                    )
                self.assertEqual(ctx.exception.code, 400)

                # 2) 全文双栏对比接口：一次性返回完整 TXT 正文、章节对齐、首处差异行及全文检索
                q_cmp = urllib.parse.urlencode(
                    {"left": "陆小凤传奇_全本.txt", "right": "陸小鳳傳奇_GBK舊版.txt"}
                )
                cmp_data = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/compare/full?{q_cmp}"
                    ).read()
                )
                self.assertEqual(cmp_data["left"]["content"], left_txt)
                self.assertEqual(cmp_data["right"]["content"], right_txt)
                self.assertFalse(cmp_data["left"]["has_more"])
                self.assertFalse(cmp_data["right"]["has_more"])

                markers = cmp_data["markers"]
                self.assertFalse(markers["identical_raw"])
                # 第 10 章正文位于第 20 行（每章 2 行：标题行 + 正文行，第 10 章正文即 line 20）
                self.assertEqual(markers["first_diff"]["kind"], "content_diff")
                self.assertEqual(markers["first_diff"]["left_line"], 20)
                self.assertEqual(markers["first_diff"]["right_line"], 20)
                self.assertIsNotNone(markers["shorter_end"])
                self.assertEqual(markers["shorter_end"]["shorter_side"], "right")
                self.assertEqual(len(markers["chapters"]), 25)

                # 分页窗口测试（小窗口 limit=2000）
                paged_data = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/compare/full?{q_cmp}&limit=500"
                    ).read()
                )
                # limit 最小保护阈值为 2000，若全文 < 2000 则一次读完；构造跨简繁全文检索校验
                q_search = urllib.parse.urlencode(
                    {
                        "left": "陆小凤传奇_全本.txt",
                        "right": "陸小鳳傳奇_GBK舊版.txt",
                        "q": "獨有差異正文",
                    }
                )
                search_data = json.loads(
                    urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/api/compare/full?{q_search}"
                    ).read()
                )
                self.assertTrue(search_data["search_hit"]["found"])
                self.assertEqual(search_data["search_hit"]["right_match_line"], 20)
                self.assertIsNotNone(paged_data["left"]["content"])

                # 3) 独立全屏对比页面路由 /compare
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/compare?{q_cmp}"
                ) as html_resp:
                    self.assertEqual(html_resp.status, 200)
                    html_str = html_resp.read().decode("utf-8")
                    self.assertIn("TXT 全文并排对比阅读器", html_str)
            finally:
                srv.shutdown()
                srv.server_close()


if __name__ == "__main__":
    unittest.main()
