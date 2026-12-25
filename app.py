#!/usr/bin/env python3
"""
NAS TXT 小说查重与安全清理服务 (Novel Duplicate Finder) v1.6.0

核心特性（纯 Python 3.11+ 标准库，零爬虫/视频/第三方依赖）：
1. 10万+ 大规模书库高性能与极低空闲内存引擎：
   - 跨进程确定性 64-bit BLAKE2b 内容定义切块指纹 + C 原生紧凑 array('Q') 存储；
   - 冷启动按需延迟加载分组快照 + 空闲 TTL 自动卸载缓存 + Linux glibc malloc_trim(0) 主动归还物理页，大幅消除任务后 ~300MB 闲置驻留；
   - GroupFileView / DuplicateGroup 全量启用 __slots__ 与零深拷贝 to_dict() 序列化，SQLite 禁用 mmap、限制页缓存并在任务后自动截断 WAL；
   - SQLite 批量事务持久化指纹缓存（每 500 文件或 15s 批量提交，严禁逐文件写盘/fsync）。
2. 纯本地离线简繁通配查重：
   - 内置 2499 组繁简汉字、港台异体字与引号对称归一化映射（按需懒加载并在空闲时释放，0 常驻内存开销，绝不修改原小说文件及原始路径/摘要）；
   - 支持通过环境变量 ENABLE_TRAD_TO_SIMP、命令行或 WebUI/API 开关自由控制，并与 SQLite 断点指纹库模式自动联动校验。
3. 多维排序与按相似度确定性排序：
   - 支持按相似度升降序（默认降序）及确定性多级 tie-breaker（组类型 -> 可释放字节 -> 最大字数 -> 文件数 -> 基准路径字典序），支持候选集预过滤且完全向后兼容。
4. 断点续传与异常/重启恢复：
   - 支持中断或容器重启后选择“接着断点继续扫描”或“重新全量扫描”，原子 JSON 落盘保留阶段成果。
5. 全文 TXT 直接打开与双栏全文并排对比 + 100%包含子集自动归入完全重复组 + 批量安全隔离实时进度条 + 审计日志 + 一键无损还原。
"""

from __future__ import annotations

import argparse
import array
import ctypes
import functools
import gc
import hashlib
import json
import os
import re
import shutil
import signal
import sqlite3
import stat
import sys
import threading
import time
import traceback
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import zip_longest
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set, Tuple
from urllib.parse import parse_qs, quote, urlparse


APP_VERSION = os.environ.get("APP_VERSION", "1.6.0").strip() or "1.6.0"


def _parse_bool_flag(val: Any, default: bool = True) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    if s in ("1", "true", "yes", "on", "y"):
        return True
    if s in ("0", "false", "no", "off", "n"):
        return False
    return default


# 默认开启离线简繁归一化匹配（支持环境变量 ENABLE_TRAD_TO_SIMP=0/1 控制）
DEFAULT_ENABLE_T2S = _parse_bool_flag(os.environ.get("ENABLE_TRAD_TO_SIMP"), True)

# ==================== 全局性能与内存保护常量 ====================

# 单文件体积保护上限（默认 50MB ≈ 1700 万汉字，防止误扫入百兆日志/转储 .txt 撑爆内存）
DEFAULT_MAX_FILE_MB = 50
# 空闲状态自动卸载内存分组快照的默认超时秒数（默认 600s = 10 分钟，设为 0 可禁用卸载；卸载后磁盘快照完整保留，下次访问自动透明重载）
DEFAULT_IDLE_CACHE_TTL_SEC = 600
# 首尾摘要预览单段最大字符数（适度精简减少数万重复项时的字符串常驻体积）
PREVIEW_EXCERPT_LIMIT = 150
# 单唯一代表文本在内存中保留的最大切块哈希数（1024 * 8B = 8KB 封顶，均值 ~2.2KB，10 万书库亦轻巧平稳）
MAX_CHUNKS_PER_FILE = 1024
# SQLite 指纹库批量事务提交阈值（严禁逐文件 commit/fsync）
SQLITE_BATCH_FILES = 500
SQLITE_BATCH_INTERVAL_SEC = 15.0
# 轻量状态文件落盘间隔（大幅放宽，杜绝高频磁盘写入）
STATE_FLUSH_FILES = 1000
STATE_FLUSH_INTERVAL_SEC = 12.0
# 阶段性分组快照最小间隔（仅做 O(1) 增量精确组快照，不触发 O(N^2) 滚雪球重算）
STAGE_SNAPSHOT_FILES = 4000
STAGE_SNAPSHOT_INTERVAL_SEC = 25.0
# 倒排索引单个切块最大允许关联的代表作品数（常量封顶，彻底消灭 10 万文件下高频套话块导致的平方级爆炸）
MAX_INVERTED_POSTING_LEN = 48

EMPTY_UINT64_ARRAY = array.array("Q")

# ==================== 1. 时间格式化与原子写入工具 ====================


def format_duration_sec(seconds: float) -> str:
    """
    将真实流逝秒数按标准六十进制格式化为可读耗时字符串：
    - 0 ~ 59 秒   -> '0s' .. '59s'
    - 60 ~ 3599 秒 -> '1m 00s' .. '59m 59s'
    - >= 3600 秒   -> '1h 00m 00s' ..
    """
    total_sec = max(0, int(seconds or 0))
    if total_sec < 60:
        return f"{total_sec}s"
    mins, sec = divmod(total_sec, 60)
    if mins < 60:
        return f"{mins}m {sec:02d}s"
    hours, mins = divmod(mins, 60)
    return f"{hours}h {mins:02d}m {sec:02d}s"


def _atomic_write_json(target_path: Path, payload: Any, compact: bool = False) -> None:
    """
    原子写入 JSON 快照文件（同目录临时文件 + flush + fsync + os.replace）：
    确保即使容器在写入瞬间遭遇断电、重启或 OOM 强杀，也绝不会产生写半截的损坏 JSON。
    大规模分组快照启用 compact=True 紧凑序列化，体积减小约 40%，序列化速度提升一倍。
    """
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(
        f".{target_path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
    )
    try:
        if compact:
            serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        else:
            serialized = json.dumps(payload, ensure_ascii=False, indent=2)
        with tmp_path.open("w", encoding="utf-8") as f:
            f.write(serialized)
            f.flush()
            os.fsync(f.fileno())
        os.replace(str(tmp_path), str(target_path))
    except Exception:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise


def _safe_format_mtime(mtime: float) -> str:
    """安全格式化文件修改时间，防止 NAS 异常时间戳触发 OverflowError / OSError。"""
    try:
        return datetime.fromtimestamp(mtime).strftime("%Y-%m-%d %H:%M")
    except (OSError, OverflowError, ValueError):
        return "未知时间"


# Linux glibc malloc_trim 句柄缓存与离线简繁映射懒加载表（空闲回收时一并卸载，零闲置内存负担）
_LIBC_MALLOC_TRIM: Any = None
_LIBC_CHECKED: bool = False
_T2S_TABLE: Optional[Dict[int, int]] = None

# 离线繁简/港台异体字及引号对称归一化字符表（2499 组幂等映射，仅用于计算指纹与相似度，绝不改动原文件）
_T2S_TRAD = "「」『』丟並乾亂亙亞伋伕佇佈佔佪併來侖侶侷俁係俠倀倆倉個們倖倣倫偉側偵偺偽傑傖傘備傢傭傯傳傴債傷傾僂僅僇僉僑僕僥僨僱價儀儂億儅儈儉儐儔儕儘償優儲儷儸儺儻儼兇兌兒兗內兩冊冑冪凈凍凜凱別刪剄則剋剎剛剝剮剴創剷劃劇劉劊劌劍劑劔劻勁動勗務勛勝勞勢勣勦勱勵勸勻匭匯匱區協卹卻厙厭厲厴參叢吋吳吶呂呎咼員唄唸問啓啞啟啣喚喪喫喬單喲嗆嗇嗎嗚嗩嗶嘆嘍嘔嘖嘗嘜嘩嘮嘯嘰嘵嘸噁噓噠噥噦噯噲噴噸噹嚀嚇嚌嚐嚕嚙嚥嚦嚨嚮嚳嚴嚶囀囁囂囅囈囉囌囑囪圇國圍園圓圖團坰埡執堅堊堝堯報場堿塊塋塏塒塗塢塤塵塹墊墑墜墮墳墻墾壇壎壓壘壙壚壞壟壢壩壯壺壽夠夢夥夾奐奧奩奪奮妝妳姍姦姪娛婁婦婭媧媯媼媽嫗嫵嫻嬈嬋嬌嬙嬝嬡嬤嬪嬰嬸孃孌孫學孿宮寢實寧審寫寬寵寶將專尋對導尷屆屜屝屢層屨屬岡岧峯峴島峽崍崗崙崠崢崳嵐嵒嶁嶄嶇嶗嶠嶧嶸嶺嶼嶽巋巑巒巔巖巰巹帥師帳帶幀幃幗幘幟幣幫幬幹幾庂庫廁廂廄廈廚廝廟廠廡廢廣廩廬廱廳弒弔弳張強彆彈彊彌彎彙彥彫彿後徑從徠復徬徹恆恥悅悵悶悽惡惱惲惻愛愜愨愴愷愾慄慇態慍慘慚慟慣慪慫慮慳慶慼憂憊憐憑憒憚憤憫憮憲憶懇應懌懍懞懟懣懨懲懶懷懸懺懼懾戀戇戉戔戧戩戰戲戶扐扠扢扺抃抆抎抴拋挶挾捍捨捫捲掃掄掙掛採揀揚換揮揹搆損搖搗搟搶摑摜摟摯摳摶摻撈撐撓撚撟撢撣撥撫撲撳撻撾撿擁擄擇擊擋擔據擠擣擬擯擰擱擲擴擷擺擻擼擾攄攆攏攔攖攙攛攜攝攢攣攤攪攬攷敗敘敵數斂斃斕斬斷於旂昇時晉晝晞暈暉暘暢暫暱暸曄曆曇曉曖曠曬書會朧朮杇東枙枴柵桿梔條梟棄棖棗棟棧棲椏楊楓楨業極榦榪榮榿槃構槍槓槧槨槳樁樂樅樑樓標樞樣樸樹樺橈橋機橢橫檁檉檔檜檢檣檯檳檸檻櫃櫓櫚櫛櫝櫞櫟櫥櫧櫨櫪櫬櫳櫸櫺櫻欄權欏欒欖欞欽歎歐歟歡歲歷歸歿殘殞殤殫殮殯殲殺殼毀毆毌毬毿氈氌氣氫氬氳氾汍汎汙決沒沖況洩洶浬浹涇涼淒淚淥淨淪淵淶淺渙減渦測渾湊湞湧湯溈準溝溫溼滄滅滌滎滬滯滲滷滸滾滿漁漚漢漣漬漲漸漿潁潑潔潛潟潤潯潰潷潿澀澆澇澗澠澤澩澮澱濁濃濕濘濛濟濤濫濰濱濺濼濾瀅瀆瀉瀋瀏瀕瀘瀝瀟瀠瀧瀨瀰瀲瀾灃灄灑灕灘灝灣灤災為烏烴無煉煒煙煢煥煩煬熒熗熱熾燁燄燈燉燐燒燙燜營燦燬燭燴燼燾爍爐爛爭爺爾牀牆牘牠牪牴牽犖犛犢犧狀狹狽猙猶猻獄獅獎獨獪獫獮獰獲獵獷獸獺獻獼玀玆玨珮現琺琿瑋瑣瑤瑩瑪瑯璉璣璦環璽瓊瓏瓔瓖瓚甌甕產甦畝畢畧畫畬異當疇疊疿痙痠痲痳痺瘋瘍瘓瘞瘡瘧瘺療癆癇癉癘癟癡癢癤癥癩癬癭癮癰癱癲發皚皰皸皺皻盜盞盡監盤盧盪眥眾睏睜睞睪瞇瞞瞭瞼矇矓矚矯砲硃硤硨硯碩碭確碼磚磣磧磯磽礎礙礦礪礫礬礱祂祅祇祐祕祿禍禎禦禪禮禰禱禿秈稅稈稜稟種稱穀穌積穎穡穢穩穫窩窪窮窯窶窺竄竅竇竊競笻筆筍筧箄箇箋箏節範築篋篠篤篩篳簀簍簑簞簡簣簫簷簽簾籃籌籐籜籟籠籤籥籩籪籬籮籲粧粵糝糞糢糧糰糲糴糶糾紀紂約紅紆紇紈紉紋納紐紓純紕紗紙級紛紜紡細紱紲紳紹紺紼紿絀終絃組絆絎結絕絛絞絡絢給絨統絲絳絹綁綃綆綈綏經綜綞綠綢綣綫綬維綰綱網綴綵綸綹綺綻綽綾綿緄緇緊緋緒緗緘緙線緝緞締緡緣緦編緩緬緯緱緲練緶緹緻縈縉縊縋縐縑縚縛縝縞縟縣縫縭縮縯縱縲縳縴縵縶縷縹總績繃繅繆繈繒織繕繚繞繡繢繩繪繫繭繯繰繳繹繼繽繾纈纊續纍纏纓纔纖纘纜缽罈罌罰罵罷羅羆羈羋羣羥羨義習翹耑耬聖聞聯聰聲聳聵聶職聹聽聾肅脅脈脛脣脧脩脫脹腎腡腦腫腳腸膃膚膠膩膽膾膿臉臍臏臘臚臟臠臥臨臺與興舉舊舘艙艣艤艦艫艱艷艸芐芻苧茍茲荊莊莖莢莧華菴萇萊萬萵葉葒著葦葯葷蒔蒞蒼蓀蓋蓮蓯蓽蔆蔔蔞蔣蔥蔦蔭蕁蕆蕎蕓蕕蕘蕢蕩蕪蕭蕷薈薊薌薑薔薟薦薧薩薺藉藍藎藝藥藪藶藷藹藺蘄蘆蘇蘊蘋蘗蘚蘞蘢蘭蘺蘿處虛虜號虧蛺蛻蜆蝕蝦蝸螄螞螢螻蟄蟈蟣蟬蟯蟲蟶蟻蠅蠆蠐蠑蠔蠟蠣蠱蠶蠻衆衊術衛衝衞衹袞裊裏補裝裡製複褲褳褸褻襖襝襠襤襪襬襯襲覆覈見規覓視覘覡覦親覬覯覲覷覺覽覿觀觔觴觶觸訂訃計訊訌討訐訓訕訖託記訛訝訟訢訣訥訪設許訴訶診註証詁詆詎詐詒詔評詘詛詞詠詡詢詣試詩詫詬詭詮詰話該詳詵詼詿誄誅誆誇誌認誑誒誕誘誚語誠誡誣誤誥誦誨說誰課誶誹誼調諂諄談諉請諍諏諑諒論諗諛諜諞諢諤諦諧諫諭諮諱諳諶諷諸諺諼諾謀謁謂謄謅謊謎謐謔謖謗謙謚講謝謠謨謫謬謳謹謾證譎譏譖識譙譚譜譟譫譯議譴護譽讀變讎讒讓讕讖讚讜讞豈豎豐豔豬貍貓貝貞負財貢貧貨販貪貫責貯貰貲貳貴貶買貸貺費貼貽貿賀賁賂賃賄賅資賈賊賑賒賓賕賚賜賞賠賡賢賣賤賦賧質賬賭賴賺賻購賽賾贄贅贈贊贍贏贐贓贖贗贛趕趙趨趲跡跼踐踡踫踴蹌蹕蹠蹣蹤蹺躉躊躋躍躑躒躓躕躚躡躥躦躪軀車軋軌軍軒軔軛軟軫軸軹軺軻軼軾較輅輇載輊輒輓輔輕輛輜輝輞輟輥輦輩輪輯輳輸輻輾輿轂轄轅轆轉轍轎轔轟轡轢轤辦辭辮辯農迆迴迺逕這連週進遊運過達違遙遜遞遠適遲遷選遺遼邁還邇邊邏邐邨郃郟郵鄆鄉鄒鄔鄖鄧鄭鄰鄲鄴鄶鄺酈醃醜醞醫醬釀釁釃釅釋釐釓釔釕釗釘釙針釣釤釦釧釩釬釵釷釹鈀鈁鈄鈉鈍鈐鈑鈔鈕鈞鈣鈥鈦鈧鈮鈰鈳鈴鈷鈸鈹鈺鈽鈾鈿鉀鉅鉆鉈鉉鉋鉍鉑鉗鉚鉛鉞鉤鉦鉬鉭鉸鉺鉻鉿銀銃銅銑銓銖銘銚銜銠銣銥銦銨銩銪銫銬銲銳銷銹銻銼鋁鋃鋅鋇鋌鋏鋒鋝鋟鋤鋦鋨鋪鋮鋯鋰鋱鋸鋼錁錄錆錈錐錒錕錘錙錚錛錟錠錢錦錨錫錮錯錳錶錸鍆鍇鍊鍋鍍鍔鍘鍛鍤鍥鍬鍰鍵鍶鍺鍾鎂鎊鎔鎖鎗鎘鎢鎣鎦鎧鎩鎪鎬鎮鎰鎳鎵鏃鏇鏈鏌鏍鏑鏗鏘鏜鏝鏞鏟鏡鏢鏤鏨鏵鏷鏹鏽鐃鐉鐋鐐鐒鐓鐔鐘鐙鐠鐨鐫鐮鐲鐳鐵鐸鐺鐽鐿鑄鑊鑌鑑鑒鑠鑣鑤鑭鑰鑲鑷鑼鑽鑾鑿長門閂閃閆閉開閌閎閏閑閒間閔閘閡閣閤閥閨閩閫閬閭閱閶閹閻閼閽閾閿闃闆闈闊闋闌闐闔闕闖關闞闡闢闥阨阯陘陜陝陣陰陳陸陽隄隉隊階隕際隨險隱隴隸隻雋雖雙雛雜雞離難雲電霑霤霧霽靂靄靈靚靜靦靨鞏鞦韁韃韆韉韋韌韓韙韜韞韻響頁頂頃項順頇須頊頌頎頏預頑頒頓頗領頜頡頤頦頭頰頷頸頹頻顆題額顎顏顓願顙顛類顢顥顧顫顯顰顱顳顴風颮颯颱颳颶颺颼飄飆飛飢飩飪飫飭飯飲飴飼飽飾餃餅餉養餌餑餒餓餘餚餛餞餡館餳餵餼餽餾餿饃饅饈饉饋饌饑饒饗饜饞馬馭馮馱馳馴駁駐駑駒駔駕駘駙駛駝駟駢駭駱駿騁騅騍騎騏騖騙騫騭騮騰騶騷騸騾驀驁驂驃驄驅驊驍驏驕驗驚驛驟驢驤驥驪骯髏髒體髕髖髮鬆鬍鬚鬢鬥鬧鬨鬩鬮鬱魎魘魚魯魴魷鮐鮑鮒鮚鮞鮪鮫鮭鮮鯀鯁鯇鯉鯊鯔鯖鯛鯡鯢鯤鯧鯨鯪鯫鯰鯽鰈鰉鰍鰒鰓鰣鰥鰨鰩鰭鰱鰲鰳鰷鰹鰻鰾鱈鱉鱒鱔鱖鱗鱘鱟鱧鱭鱷鱸鱺鳥鳧鳩鳳鳴鳶鴆鴇鴉鴕鴛鴝鴟鴣鴦鴨鴯鴰鴻鴿鵂鵑鵒鵓鵜鵝鵠鵡鵪鵬鵯鵲鶇鶉鶘鶚鶩鶯鶱鶴鶻鶼鶿鷂鷓鷗鷙鷚鷥鷦鷯鷲鷳鷴鷸鷹鷺鸕鸚鸛鸝鸞鹵鹹鹺鹼鹽麗麥麩麵麼黃黌點黨黲黴黷黽黿鼇鼉鼕鼴齊齋齏齒齔齙齜齟齠齡齣齦齧齪齬齲齷龍龐龔龕龜"
_T2S_SIMP = "“”‘’丢并干乱亘亚汲夫伫布占徊并来仑侣局俣系侠伥俩仓个们幸仿伦伟侧侦咱伪杰伧伞备家佣偬传伛债伤倾偻仅戮佥侨仆侥偾雇价仪侬亿当侩俭傧俦侪尽偿优储俪罗傩傥俨凶兑儿兖内两册胄幂净冻凛凯别删刭则克刹刚剥剐剀创铲划剧刘刽刿剑剂剑匡劲动勖务勋胜劳势积剿劢励劝匀匦汇匮区协恤却厍厌厉厣参丛寸吴呐吕尺呙员呗念问启哑启衔唤丧吃乔单哟呛啬吗呜唢哔叹喽呕啧尝唛哗唠啸叽哓呒恶嘘哒哝哕嗳哙喷吨当咛吓哜尝噜啮咽呖咙向喾严嘤啭嗫嚣冁呓罗苏嘱囱囵国围园圆图团垧垭执坚垩埚尧报场碱块茔垲埘涂坞埙尘堑垫墒坠堕坟墙垦坛埙压垒圹垆坏垄坜坝壮壶寿够梦伙夹奂奥奁夺奋妆你姗奸侄娱娄妇娅娲妫媪妈妪妩娴娆婵娇嫱袅嫒嬷嫔婴婶娘娈孙学孪宫寝实宁审写宽宠宝将专寻对导尴届屉扉屡层屦属冈迢峰岘岛峡崃岗仑岽峥嵛岚岩嵝崭岖崂峤峄嵘岭屿岳岿漓峦巅岩巯卺帅师帐带帧帏帼帻帜币帮帱干几仄库厕厢厩厦厨厮庙厂庑废广廪庐痈厅弑吊弪张强别弹强弥弯汇彦雕佛后径从徕复旁彻恒耻悦怅闷凄恶恼恽恻爱惬悫怆恺忾栗殷态愠惨惭恸惯怄怂虑悭庆戚忧惫怜凭愦惮愤悯怃宪忆恳应怿檩蒙怼懑恹惩懒怀悬忏惧慑恋戆钺戋戗戬战戏户仂叉扦抵拚擦殒曳抛局挟扞舍扪卷扫抡挣挂采拣扬换挥背构损摇捣擀抢掴掼搂挚抠抟掺捞撑挠捻挢掸掸拨抚扑揿挞挝捡拥掳择击挡担据挤捣拟摈拧搁掷扩撷摆擞撸扰摅撵拢拦撄搀撺携摄攒挛摊搅揽考败叙敌数敛毙斓斩断于旗升时晋昼曦晕晖阳畅暂昵了晔历昙晓暧旷晒书会胧术圬东栀拐栅杆栀条枭弃枨枣栋栈栖桠杨枫桢业极干杩荣桤盘构枪杠椠椁桨桩乐枞梁楼标枢样朴树桦桡桥机椭横檩柽档桧检樯台槟柠槛柜橹榈栉椟橼栎橱槠栌枥榇栊榉棂樱栏权椤栾榄棂钦叹欧欤欢岁历归殁残殒殇殚殓殡歼杀壳毁殴毋球毵毡氇气氢氩氲泛丸泛污决没冲况泄汹里浃泾凉凄泪渌净沦渊涞浅涣减涡测浑凑浈涌汤沩准沟温湿沧灭涤荥沪滞渗卤浒滚满渔沤汉涟渍涨渐浆颍泼洁潜泻润浔溃滗涠涩浇涝涧渑泽泶浍淀浊浓湿泞蒙济涛滥潍滨溅泺滤滢渎泻渖浏濒泸沥潇潆泷濑弥潋澜沣滠洒漓滩灏湾滦灾为乌烃无炼炜烟茕焕烦炀荧炝热炽烨焰灯炖磷烧烫焖营灿毁烛烩烬焘烁炉烂争爷尔床墙牍它瘪抵牵荦犁犊牺状狭狈狰犹狲狱狮奖独狯猃猕狞获猎犷兽獭献猕猡兹珏佩现珐珲玮琐瑶莹玛琅琏玑瑷环玺琼珑璎镶瓒瓯瓮产苏亩毕略画畲异当畴叠痱痉酸麻麻痹疯疡痪瘗疮疟瘘疗痨痫瘅疠瘪痴痒疖症癞癣瘿瘾痈瘫癫发皑疱皲皱隳盗盏尽监盘卢荡眦众困睁睐睾眯瞒了睑蒙胧瞩矫炮朱硖砗砚硕砀确码砖碜碛矶硗础碍矿砺砾矾砻他祆只佑秘禄祸祯御禅礼祢祷秃籼税秆棱禀种称谷稣积颖穑秽稳获窝洼穷窑窭窥窜窍窦窃竞筇笔笋笕箅个笺筝节范筑箧筱笃筛筚箦篓蓑箪简篑箫檐签帘篮筹藤箨籁笼签龠笾簖篱箩吁妆粤糁粪馍粮团粝籴粜纠纪纣约红纡纥纨纫纹纳纽纾纯纰纱纸级纷纭纺细绂绁绅绍绀绋绐绌终弦组绊绗结绝绦绞络绚给绒统丝绦绢绑绡绠绨绥经综缍绿绸绻线绶维绾纲网缀彩纶绺绮绽绰绫绵绲缁紧绯绪缃缄缂线缉缎缔缗缘缌编缓缅纬缑缈练缏缇致萦缙缢缒绉缣绦缚缜缟缛县缝缡缩演纵缧缚纤缦絷缕缥总绩绷缫缪襁缯织缮缭绕绣缋绳绘系茧缳缲缴绎继缤缱缬纩续累缠缨才纤缵缆钵坛罂罚骂罢罗罴羁芈群羟羡义习翘端耧圣闻联聪声耸聩聂职聍听聋肃胁脉胫唇睃修脱胀肾脶脑肿脚肠腽肤胶腻胆脍脓脸脐膑腊胪脏脔卧临台与兴举旧馆舱橹舣舰舻艰艳艹苄刍苎苟兹荆庄茎荚苋华庵苌莱万莴叶荭着苇药荤莳莅苍荪盖莲苁荜菱卜蒌蒋葱茑荫荨蒇荞芸莸荛蒉荡芜萧蓣荟蓟芗姜蔷莶荐槁萨荠借蓝荩艺药薮苈薯蔼蔺蕲芦苏蕴苹蘖藓蔹茏兰蓠萝处虚虏号亏蛱蜕蚬蚀虾蜗蛳蚂萤蝼蛰蝈虮蝉蛲虫蛏蚁蝇虿蛴蝾蚝蜡蛎蛊蚕蛮众蔑术卫冲卫只衮袅里补装里制复裤裢褛亵袄裣裆褴袜摆衬袭复核见规觅视觇觋觎亲觊觏觐觑觉览觌观筋觞觯触订讣计讯讧讨讦训讪讫托记讹讶讼欣诀讷访设许诉诃诊注证诂诋讵诈诒诏评诎诅词咏诩询诣试诗诧诟诡诠诘话该详诜诙诖诔诛诓夸志认诳诶诞诱诮语诚诫诬误诰诵诲说谁课谇诽谊调谄谆谈诿请诤诹诼谅论谂谀谍谝诨谔谛谐谏谕谘讳谙谌讽诸谚谖诺谋谒谓誊诌谎谜谧谑谡谤谦谥讲谢谣谟谪谬讴谨谩证谲讥谮识谯谭谱噪谵译议谴护誉读变雠谗让谰谶赞谠谳岂竖丰艳猪狸猫贝贞负财贡贫货贩贪贯责贮贳赀贰贵贬买贷贶费贴贻贸贺贲赂赁贿赅资贾贼赈赊宾赇赉赐赏赔赓贤卖贱赋赕质账赌赖赚赙购赛赜贽赘赠赞赡赢赆赃赎赝赣赶赵趋趱迹局践蜷碰踊跄跸跖蹒踪跷趸踌跻跃踯跞踬蹰跹蹑蹿躜躏躯车轧轨军轩轫轭软轸轴轵轺轲轶轼较辂辁载轾辄挽辅轻辆辎辉辋辍辊辇辈轮辑辏输辐辗舆毂辖辕辘转辙轿辚轰辔轹轳办辞辫辩农迤回乃迳这连周进游运过达违遥逊递远适迟迁选遗辽迈还迩边逻逦村合郏邮郓乡邹邬郧邓郑邻郸邺郐邝郦腌丑酝医酱酿衅酾酽释厘钆钇钌钊钉钋针钓钐扣钏钒钎钗钍钕钯钫钭钠钝钤钣钞钮钧钙钬钛钪铌铈钶铃钴钹铍钰钸铀钿钾钜钻铊铉刨铋铂钳铆铅钺钩钲钼钽铰铒铬铪银铳铜铣铨铢铭铫衔铑铷铱铟铵铥铕铯铐焊锐销锈锑锉铝锒锌钡铤铗锋锊锓锄锔锇铺铖锆锂铽锯钢锞录锖锩锥锕锟锤锱铮锛锬锭钱锦锚锡锢错锰表铼钔锴链锅镀锷铡锻锸锲锹锾键锶锗钟镁镑熔锁枪镉钨蓥镏铠铩锼镐镇镒镍镓镞镟链镆镙镝铿锵镗镘镛铲镜镖镂錾铧镤镪锈铙铣铴镣铹镦镡钟镫镨镄镌镰镯镭铁铎铛钽镱铸镬镔监鉴铄镳刨镧钥镶镊锣钻銮凿长门闩闪闫闭开闶闳闰闲闲间闵闸阂阁合阀闺闽阃阆闾阅阊阉阎阏阍阈阌阒板闱阔阕阑阗阖阙闯关阚阐辟闼厄址陉陕陕阵阴陈陆阳堤陧队阶陨际随险隐陇隶只隽虽双雏杂鸡离难云电沾溜雾霁雳霭灵靓静腼靥巩秋缰鞑千鞯韦韧韩韪韬韫韵响页顶顷项顺顸须顼颂颀颃预顽颁顿颇领颌颉颐颏头颊颔颈颓频颗题额颚颜颛愿颡颠类颟颢顾颤显颦颅颞颧风飑飒台刮飓扬飕飘飙飞饥饨饪饫饬饭饮饴饲饱饰饺饼饷养饵饽馁饿余肴馄饯馅馆饧喂饩馈馏馊馍馒馐馑馈馔饥饶飨餍馋马驭冯驮驰驯驳驻驽驹驵驾骀驸驶驼驷骈骇骆骏骋骓骒骑骐骛骗骞骘骝腾驺骚骟骡蓦骜骖骠骢驱骅骁骣骄验惊驿骤驴骧骥骊肮髅脏体髌髋发松胡须鬓斗闹哄阋阄郁魉魇鱼鲁鲂鱿鲐鲍鲋鲒鲕鲔鲛鲑鲜鲧鲠鲩鲤鲨鲻鲭鲷鲱鲵鲲鲳鲸鲮鲰鲶鲫鲽鳇鳅鳆鳃鲥鳏鳎鳐鳍鲢鳌鳓鲦鲣鳗鳔鳕鳖鳟鳝鳜鳞鲟鲎鳢鲚鳄鲈鲡鸟凫鸠凤鸣鸢鸩鸨鸦鸵鸳鸲鸱鸪鸯鸭鸸鸹鸿鸽鸺鹃鹆鹁鹈鹅鹄鹉鹌鹏鹎鹊鸫鹑鹕鹗鹜莺骞鹤鹘鹣鹚鹞鹧鸥鸷鹨鸶鹪鹩鹫鹇鹇鹬鹰鹭鸬鹦鹳鹂鸾卤咸鹾硷盐丽麦麸面麽黄黉点党黪霉黩黾鼋鳌鼍冬鼹齐斋齑齿龀龅龇龃龆龄出龈啮龊龉龋龌龙庞龚龛龟"


def normalize_trad_to_simp(text: str) -> str:
    """
    将输入文本中的繁体字、港台常见异体字及繁体引号离线归一化为简体形式（C 层 str.translate 高速转换）。
    映射表按需延迟构建，并在空闲内存回收 (release_idle_memory) 时自动释放字典缓存。
    """
    global _T2S_TABLE
    if not text:
        return ""
    tbl = _T2S_TABLE
    if tbl is None:
        tbl = str.maketrans(_T2S_TRAD, _T2S_SIMP)
        _T2S_TABLE = tbl
    return text.translate(tbl)


def release_idle_memory() -> bool:
    """
    主动卸载按需构建的繁简字典缓存、执行垃圾回收并尝试调用 Linux glibc malloc_trim(0) 将空闲堆页归还内核。
    返回: 是否成功调用了底层 malloc_trim。
    """
    global _LIBC_MALLOC_TRIM, _LIBC_CHECKED, _T2S_TABLE
    _T2S_TABLE = None
    gc.collect()
    if not _LIBC_CHECKED:
        _LIBC_CHECKED = True
        if sys.platform.startswith("linux"):
            try:
                libc = ctypes.CDLL("libc.so.6")
                trim_fn = getattr(libc, "malloc_trim", None)
                if trim_fn is not None:
                    trim_fn.argtypes = [ctypes.c_size_t]
                    trim_fn.restype = ctypes.c_int
                    _LIBC_MALLOC_TRIM = trim_fn
            except Exception:
                _LIBC_MALLOC_TRIM = None

    if _LIBC_MALLOC_TRIM is not None:
        try:
            _LIBC_MALLOC_TRIM(0)
            return True
        except Exception:
            return False
    return False


def get_process_rss_mb() -> float:
    """读取当前进程常驻物理内存 RSS (MB)，用于容器健康检查与内存减负效果观测。"""
    if sys.platform.startswith("linux"):
        try:
            status_text = Path("/proc/self/status").read_text(encoding="utf-8")
            for line in status_text.splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return round(int(parts[1]) / 1024.0, 2)
        except Exception:
            pass
    return 0.0


# ==================== 2. 中文小说与 Discuz! 文本清洗及确定性指纹 ====================

_DISCUZ_TIME_EXPR = (
    r"(?:"
    r"\d{4}[-/]\d{1,2}[-/]\d{1,2}[ \t]+\d{1,2}:\d{2}(?::\d{2})?"
    r"|(?:昨天|前天)[ \t]*\d{1,2}:\d{2}"
    r"|(?:\d+|半)[ \t]*(?:天|小时|小時|分钟|分鐘|秒)前"
    r"|刚刚|剛剛"
    r")"
)

DISCUZ_PSTATUS_LINE_RE = re.compile(
    rf"^[ \t\u3000]*本帖最[后後]由[ \t]+[^\r\n]{{1,50}}?[ \t]+[于於][ \t]*{_DISCUZ_TIME_EXPR}?[ \t]*[编編][辑輯][ \t]*$"
)
DISCUZ_PSTATUS_INLINE_RE = re.compile(
    rf"^[ \t\u3000]*本帖最[后後]由[ \t]+[^\r\n]{{1,50}}?[ \t]+[于於][ \t]*{_DISCUZ_TIME_EXPR}[ \t]*[编編][辑輯][ \t]*"
)
_DISCUZ_MOD_ACTIONS = r"(?:[审審]核通[过過]|解除高亮|高亮|移[动動]|提升|置[顶頂]|下沉|[关關][闭閉]|打[开開])"
DISCUZ_THREADMOD_LINE_RE = re.compile(
    rf"^[ \t\u3000]*本(?:主[题題]|帖)由[ \t]+[^\r\n]{{1,50}}?(?:[ \t]+[于於][ \t]*{_DISCUZ_TIME_EXPR}?)?[ \t]*{_DISCUZ_MOD_ACTIONS}[ \t]*$"
)
DISCUZ_THREADMOD_INLINE_RE = re.compile(
    rf"[ \t\u3000]*本(?:主[题題]|帖)由[ \t]+[^\r\n]{{1,50}}?[ \t]+[于於][ \t]*{_DISCUZ_TIME_EXPR}?[ \t]*{_DISCUZ_MOD_ACTIONS}[ \t]*$"
)
DISCUZ_ATTACH_LINE_RE = re.compile(
    r"^[ \t\u3000]*下[载載]附件[ \t]*\([\d.]+\s*[KMG]?B\)[ \t]*(?:保存到相[册冊])?[ \t]*$",
    re.IGNORECASE,
)

ZERO_WIDTH_RE = re.compile(r"[\ufeff\u200b-\u200f\u202a-\u202e\u2060]")
ALL_WHITESPACE_RE = re.compile(r"[\s\u3000\xa0\ufeff\u200b-\u200f\u202a-\u202e\u2060]+")
NON_PURE_CHAR_RE = re.compile(r"[^\u4e00-\u9fff\u3400-\u4dbfA-Za-z0-9]+")

# 内容定义切块 (Content-Defined Chunking) 正则：均值 ~52 字/块，局部增删后 1~2 块即可重同步，大幅减少 10 万文件切块总量
CDC_CHUNK_RE = re.compile(
    r".{34,92}?[的了是在有我他她它不人这那道说来去上下里着过子看一eaotni05]|.{1,93}"
)

COPY_SUFFIX_RE = re.compile(
    r"(?:\(\d+\)|（\d+）|\[\d+\]|-\s*副本|_副本|\bcopy\b|\bbak\b|\bbackup\b|_\d{8,})",
    re.IGNORECASE,
)

VOLATILE_TITLE_RE = re.compile(
    r"[（(\[【]\s*(?:更新至|更至|连载至|完结|未完|连载中?|全文完|番外完|精校|全本|校对|\d+\s*[-~～至]\s*\d+[^）)\]】]*)\s*[）)\]】]"
    r"|(?:更新至|更至)第?[零〇一二三四五六七八九十百千万\d]+[章节回篇].*$"
    r"|(?:\(\d+\)|（\d+）|-\s*副本|_副本|\bcopy\b)"
)

CHAPTER_HEADING_RE = re.compile(
    r"^[ \t\u3000]{0,6}(?:第[零〇一二三四五六七八九十百千万壹贰叁肆伍陆柒捌玖拾佰仟萬0-9]{1,9}[章节回卷集部篇幕]|(?:楔子|序章|序言|引子|前言|番外|后记|後記|尾声|尾聲|终章|終章)(?:[ \t\u3000:：\-—]|$))[^\r\n]{0,48}",
    re.MULTILINE,
)


def decode_txt_bytes(raw: bytes) -> Tuple[str, str, bool]:
    """自动识别中文小说常见编码并解码，返回 (解码后文本, 编码名称, 是否含解码损坏字符)。"""
    if not raw:
        return "", "UTF-8", False

    if raw.startswith(b"\xef\xbb\xbf"):
        try:
            return raw.decode("utf-8-sig"), "UTF-8-BOM", False
        except UnicodeDecodeError:
            pass
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            return raw.decode("utf-16"), "UTF-16", False
        except UnicodeDecodeError:
            pass

    for enc in ("utf-8", "gb18030"):
        try:
            text = raw.decode(enc)
            return text, enc.upper(), ("\ufffd" in text)
        except UnicodeDecodeError:
            continue

    text = raw.decode("utf-8", errors="replace")
    return text, "UNKNOWN(容错)", True


def strip_discuz_and_noise(text: str) -> str:
    """按行定向剥离零宽字符与 Discuz! 编辑/审核/附件提示行（超长无换行单行仅截首尾窗口，O(1) 防回溯）。"""
    if not text:
        return ""
    cleaned = text.replace("\r\n", "\n").replace("\r", "\n")
    if ZERO_WIDTH_RE.search(cleaned):
        cleaned = ZERO_WIDTH_RE.sub("", cleaned)

    has_post_kw = ("本帖" in cleaned) or ("本主" in cleaned)
    has_attach_kw = "附件" in cleaned
    if not has_post_kw and not has_attach_kw:
        return cleaned

    out_lines: List[str] = []
    for line in cleaned.split("\n"):
        if not line:
            out_lines.append(line)
            continue

        if has_attach_kw and "附件" in line and len(line) <= 160:
            if DISCUZ_ATTACH_LINE_RE.match(line):
                continue

        if has_post_kw and ("本帖" in line or "本主" in line):
            if len(line) <= 220:
                if DISCUZ_PSTATUS_LINE_RE.match(line) or DISCUZ_THREADMOD_LINE_RE.match(line):
                    continue
                line = DISCUZ_PSTATUS_INLINE_RE.sub("", line)
                line = DISCUZ_THREADMOD_INLINE_RE.sub("", line)
            else:
                head_part = DISCUZ_PSTATUS_INLINE_RE.sub("", line[:220])
                tail_part = DISCUZ_THREADMOD_INLINE_RE.sub("", line[-220:])
                line = head_part + line[220:-220] + tail_part

        out_lines.append(line)

    return "\n".join(out_lines)


def extract_core_title(stem: str, enable_t2s: bool = True) -> str:
    """提取去除进度/副本标记后的核心书名（开启简繁通配时先做繁转简，确保《凡人修仙傳（連載）》与《凡人修仙传【全本】》同桶召回）。"""
    base = normalize_trad_to_simp(stem) if enable_t2s else stem
    t = VOLATILE_TITLE_RE.sub("", base)
    t = re.split(r"(?:作者[:：\s]|by\s+)", t, maxsplit=1, flags=re.IGNORECASE)[0]
    return NON_PURE_CHAR_RE.sub("", t).lower()


def _collapse_excerpt_slice(snippet: str) -> str:
    lines = [ln.strip() for ln in snippet.splitlines() if ln.strip()]
    return "\n".join(lines).strip()


def make_readable_excerpt(cleaned_text: str, limit: int = 200) -> Tuple[str, str]:
    """O(1) 局部首尾窗口截取摘要，避免大文件全文 splitlines。"""
    if not cleaned_text:
        return "（无有效正文内容）", "（无有效正文内容）"

    window = max(limit * 8, 2400)
    if len(cleaned_text) <= window * 2:
        joined = _collapse_excerpt_slice(cleaned_text)
        if not joined:
            return "（无有效正文内容）", "（无有效正文内容）"
        if len(joined) <= limit:
            return joined, joined
        return joined[:limit].rstrip() + "…", "…" + joined[-limit:].lstrip()

    head_joined = _collapse_excerpt_slice(cleaned_text[:window])
    tail_joined = _collapse_excerpt_slice(cleaned_text[-window:])
    if not head_joined and not tail_joined:
        joined = _collapse_excerpt_slice(cleaned_text)
        if not joined:
            return "（无有效正文内容）", "（无有效正文内容）"
        if len(joined) <= limit:
            return joined, joined
        return joined[:limit].rstrip() + "…", "…" + joined[-limit:].lstrip()

    head = (head_joined[:limit].rstrip() + "…") if len(head_joined) > limit else (head_joined or "…")
    tail = ("…" + tail_joined[-limit:].lstrip()) if len(tail_joined) > limit else (tail_joined or "…")
    return head, tail


def extract_deterministic_cdc_hashes(pure_text: str) -> Tuple[array.array, int]:
    """
    提取跨进程/跨重启 100% 确定性的 64-bit BLAKE2b 内容定义切块指纹数组：
    支持持久化写入 SQLite 并在容器重启后直接断点续传复用，单文件最多保留 1024 个 uint64（<= 8KB）。
    """
    n = len(pure_text)
    if n == 0:
        return array.array("Q"), 0

    est_chunks = n // 52
    hash_mask = 0
    if est_chunks > MAX_CHUNKS_PER_FILE * 32:
        hash_mask = 0x3F
    elif est_chunks > MAX_CHUNKS_PER_FILE * 16:
        hash_mask = 0x1F
    elif est_chunks > MAX_CHUNKS_PER_FILE * 8:
        hash_mask = 0xF
    elif est_chunks > MAX_CHUNKS_PER_FILE * 4:
        hash_mask = 0x7
    elif est_chunks > MAX_CHUNKS_PER_FILE * 2:
        hash_mask = 0x3
    elif est_chunks > MAX_CHUNKS_PER_FILE:
        hash_mask = 0x1

    blake2b = hashlib.blake2b
    from_bytes = int.from_bytes
    raw_hashes: Set[int] = set()

    for match in CDC_CHUNK_RE.finditer(pure_text):
        digest = blake2b(match.group(0).encode("utf-8"), digest_size=8).digest()
        h = from_bytes(digest, "little")
        if hash_mask == 0 or (h & hash_mask) == 0:
            raw_hashes.add(h)

    while len(raw_hashes) > MAX_CHUNKS_PER_FILE:
        hash_mask = (hash_mask << 1) | 1
        raw_hashes = {h for h in raw_hashes if (h & hash_mask) == 0}

    compact_arr = array.array("Q", sorted(raw_hashes))
    raw_hashes.clear()
    return compact_arr, hash_mask


def extract_probes_from_pure(pure_text: str) -> Tuple[str, ...]:
    """按需从纯文字序列生成最多 20 个均匀分布探针子串（不常驻内存，仅在短篇或临界相似度对复核时即时提取）。"""
    n = len(pure_text)
    if n == 0:
        return ()
    if n < 16:
        return (pure_text,)
    win = min(32, max(12, n // 18))
    max_start = n - win
    num_probes = min(20, max(4, n // max(1, win)))
    if max_start == 0 or num_probes <= 1:
        return (pure_text[:win],)
    margin = max_start // 50 if n > 600 else 0
    span = max(1, max_start - 2 * margin)
    return tuple(
        pure_text[margin + (idx * span) // (num_probes - 1) : margin + (idx * span) // (num_probes - 1) + win]
        for idx in range(num_probes)
    )


# ==================== 3. 极简内存数据模型与 SQLite 指纹持久化仓 ====================

# SlimEntry.flags 位标志（省去每对象多个布尔与字符串字段开销）
FLAG_HAS_DECODE_ERR = 1
FLAG_IS_UTF8 = 2
FLAG_IS_CLEAN_NAME = 4


def _compute_entry_flags(filename: str, encoding: str, has_decode_error: bool) -> int:
    flags = 0
    if has_decode_error:
        flags |= FLAG_HAS_DECODE_ERR
    if encoding.startswith("UTF-8"):
        flags |= FLAG_IS_UTF8
    if not COPY_SUFFIX_RE.search(Path(filename).stem):
        flags |= FLAG_IS_CLEAN_NAME
    return flags


@dataclass(slots=True)
class SlimEntry:
    """
    扫描与聚类期驻留内存的极简文件指纹结构（使用 slots 消除 __dict__ 开销）：
    不保存摘要文本、编码名与探针字符串；同哈希重复副本自动清空 chunk_hashes，确保 10 万+ 文件内存平稳。
    """
    rel_path: str
    size_bytes: int
    mtime: float
    flags: int
    effective_chars: int
    pure_chars: int
    exact_hash: str
    core_title: str
    hash_mask: int
    chunk_hashes: array.array


@dataclass(slots=True)
class GroupFileView:
    """前端展示的组内单文件视图模型（启用 slots 消除数万对象 __dict__ 内存开销）。"""
    rel_path: str
    filename: str
    size_bytes: int
    mtime_str: str
    encoding: str
    has_decode_error: bool
    effective_chars: int
    exact_hash_short: str
    is_recommended_keep: bool
    relation_type: str  # "keep" | "exact" | "contained" | "similar"
    relation_label: str
    similarity: float
    containment: float
    char_diff: int
    head_preview: str
    tail_preview: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "filename": self.filename,
            "size_bytes": self.size_bytes,
            "mtime_str": self.mtime_str,
            "encoding": self.encoding,
            "has_decode_error": self.has_decode_error,
            "effective_chars": self.effective_chars,
            "exact_hash_short": self.exact_hash_short,
            "is_recommended_keep": self.is_recommended_keep,
            "relation_type": self.relation_type,
            "relation_label": self.relation_label,
            "similarity": self.similarity,
            "containment": self.containment,
            "char_diff": self.char_diff,
            "head_preview": self.head_preview,
            "tail_preview": self.tail_preview,
        }


@dataclass(slots=True)
class DuplicateGroup:
    """单个重复文件组（启用 slots + 零深拷贝 to_dict，替代高内存开销的 dataclasses.asdict）。"""
    group_id: int
    group_type: str  # "exact" | "similar"
    group_type_label: str
    keep_rel_path: str
    max_effective_chars: int
    removable_count: int
    removable_bytes: int
    max_similarity: float
    files: List[GroupFileView]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "group_id": self.group_id,
            "group_type": self.group_type,
            "group_type_label": self.group_type_label,
            "keep_rel_path": self.keep_rel_path,
            "max_effective_chars": self.max_effective_chars,
            "removable_count": self.removable_count,
            "removable_bytes": self.removable_bytes,
            "max_similarity": self.max_similarity,
            "files": [f.to_dict() for f in self.files],
        }


class FingerprintStore:
    """
    基于 SQLite 的本地持久化指纹与摘要仓库 (fingerprint_cache.sqlite3)：
    1. 支持批量事务提交（严禁逐文件 fsync）；
    2. 为断点续传提供 (size_bytes, mtime_ns) 一致性校验与微秒级指纹恢复；
    3. 承载 head_preview / tail_preview / encoding 等展示字段，仅在生成最终重复组视图时按需批量查询，释放常驻内存。
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._db_lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        # 限制单连接页缓存为 2MB 并禁用 mmap，防止百兆级 SQLite 指纹库映射进进程常驻 RSS
        conn.execute("PRAGMA cache_size=-2000;")
        conn.execute("PRAGMA mmap_size=0;")
        return conn

    def checkpoint_wal(self) -> None:
        """在扫描或清理任务结束后主动合并截断 WAL 日志，释放容器页缓存与磁盘占用。"""
        if not self.db_path.exists():
            return
        with self._db_lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                conn.commit()
            except sqlite3.Error:
                pass
            finally:
                conn.close()

    def _init_db(self) -> None:
        with self._db_lock:
            conn = self._connect()
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS file_fingerprints (
                        rel_path TEXT PRIMARY KEY,
                        size_bytes INTEGER NOT NULL,
                        mtime REAL NOT NULL,
                        mtime_ns INTEGER NOT NULL,
                        encoding TEXT NOT NULL,
                        has_decode_error INTEGER NOT NULL,
                        effective_chars INTEGER NOT NULL,
                        pure_chars INTEGER NOT NULL,
                        exact_hash TEXT NOT NULL,
                        core_title TEXT NOT NULL,
                        hash_mask INTEGER NOT NULL,
                        chunk_blob BLOB NOT NULL,
                        head_preview TEXT NOT NULL,
                        tail_preview TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS cache_meta (
                        meta_key TEXT PRIMARY KEY,
                        meta_val TEXT NOT NULL
                    )
                    """
                )
                conn.commit()
            finally:
                conn.close()

    def ensure_t2s_mode(self, enable_t2s: bool) -> bool:
        """
        确保 SQLite 断点指纹库的简繁归一化模式与本次扫描设置一致：
        若用户切换了“简繁通配”开关（或从无标记的旧版数据库升级），自动清空旧模式指纹并记录新模式，防止新旧指纹混用。
        返回: 是否发生了缓存重置。
        """
        desired = "1" if enable_t2s else "0"
        with self._db_lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT meta_val FROM cache_meta WHERE meta_key = 'enable_t2s'"
                ).fetchone()
                current = str(row[0]) if row else None
                reset = current != desired
                if reset:
                    conn.execute("DELETE FROM file_fingerprints")
                    conn.execute(
                        "INSERT OR REPLACE INTO cache_meta (meta_key, meta_val) VALUES ('enable_t2s', ?)",
                        (desired,),
                    )
                    conn.commit()
                return reset
            finally:
                conn.close()

    def count_cached(self) -> int:
        with self._db_lock:
            if not self.db_path.exists():
                return 0
            conn = self._connect()
            try:
                row = conn.execute("SELECT COUNT(*) FROM file_fingerprints").fetchone()
                return int(row[0]) if row else 0
            except sqlite3.Error:
                return 0
            finally:
                conn.close()

    def clear_all(self) -> None:
        with self._db_lock:
            conn = self._connect()
            try:
                conn.execute("DELETE FROM file_fingerprints")
                conn.commit()
            finally:
                conn.close()

    def load_stat_index(self) -> Dict[str, Tuple[int, int]]:
        """一次性预加载已缓存文件的 {rel_path: (size_bytes, mtime_ns)} 轻量校验字典。"""
        with self._db_lock:
            conn = self._connect()
            try:
                cur = conn.execute("SELECT rel_path, size_bytes, mtime_ns FROM file_fingerprints")
                return {row[0]: (int(row[1]), int(row[2])) for row in cur}
            finally:
                conn.close()

    def load_slim_entries_batch(self, rel_paths: List[str]) -> Dict[str, SlimEntry]:
        """按批次从 SQLite 恢复未变更文件的 SlimEntry（免重读磁盘原 .txt 文件）。"""
        if not rel_paths:
            return {}
        result: Dict[str, SlimEntry] = {}
        with self._db_lock:
            conn = self._connect()
            try:
                for start in range(0, len(rel_paths), 450):
                    chunk = rel_paths[start : start + 450]
                    placeholders = ",".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"""
                        SELECT rel_path, size_bytes, mtime, encoding, has_decode_error,
                               effective_chars, pure_chars, exact_hash, core_title, hash_mask, chunk_blob
                        FROM file_fingerprints
                        WHERE rel_path IN ({placeholders})
                        """,
                        chunk,
                    )
                    for row in cur:
                        rel = str(row[0])
                        fname = rel.rsplit("/", 1)[-1]
                        enc = str(row[3])
                        has_err = bool(row[4])
                        arr = array.array("Q")
                        blob = row[10]
                        if blob:
                            arr.frombytes(blob)
                        result[rel] = SlimEntry(
                            rel_path=rel,
                            size_bytes=int(row[1]),
                            mtime=float(row[2]),
                            flags=_compute_entry_flags(fname, enc, has_err),
                            effective_chars=int(row[5]),
                            pure_chars=int(row[6]),
                            exact_hash=str(row[7]),
                            core_title=str(row[8]),
                            hash_mask=int(row[9]),
                            chunk_hashes=arr,
                        )
            finally:
                conn.close()
        return result

    def upsert_batch(self, rows: List[Tuple[Any, ...]]) -> None:
        """单事务批量写入/更新指纹记录（每批数百条一次 commit）。"""
        if not rows:
            return
        with self._db_lock:
            conn = self._connect()
            try:
                conn.executemany(
                    """
                    INSERT OR REPLACE INTO file_fingerprints (
                        rel_path, size_bytes, mtime, mtime_ns, encoding, has_decode_error,
                        effective_chars, pure_chars, exact_hash, core_title, hash_mask,
                        chunk_blob, head_preview, tail_preview
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                conn.commit()
            finally:
                conn.close()

    def delete_paths(self, rel_paths: Iterable[str]) -> None:
        """批量移除已清理至隔离区或磁盘已不存在的文件指纹。"""
        paths = list(rel_paths)
        if not paths:
            return
        with self._db_lock:
            conn = self._connect()
            try:
                for start in range(0, len(paths), 450):
                    chunk = paths[start : start + 450]
                    placeholders = ",".join("?" for _ in chunk)
                    conn.execute(
                        f"DELETE FROM file_fingerprints WHERE rel_path IN ({placeholders})",
                        chunk,
                    )
                conn.commit()
            finally:
                conn.close()

    def fetch_display_meta(self, rel_paths: Iterable[str]) -> Dict[str, Tuple[str, bool, str, str]]:
        """仅针对命中重复组的文件，按需批量取出 (encoding, has_decode_error, head_preview, tail_preview)。"""
        paths = list(dict.fromkeys(rel_paths))
        if not paths:
            return {}
        meta: Dict[str, Tuple[str, bool, str, str]] = {}
        with self._db_lock:
            conn = self._connect()
            try:
                for start in range(0, len(paths), 450):
                    chunk = paths[start : start + 450]
                    placeholders = ",".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"""
                        SELECT rel_path, encoding, has_decode_error, head_preview, tail_preview
                        FROM file_fingerprints
                        WHERE rel_path IN ({placeholders})
                        """,
                        chunk,
                    )
                    for row in cur:
                        meta[str(row[0])] = (
                            str(row[1]),
                            bool(row[2]),
                            str(row[3]),
                            str(row[4]),
                        )
            finally:
                conn.close()
        return meta


# ==================== 4. 核心扫描、断点续传、聚类与安全隔离服务 ====================


class NovelDedupService:
    def __init__(
        self,
        scan_dir: Path,
        quarantine_dir: Path,
        default_containment: float = 0.80,
        default_similarity: float = 0.75,
        default_min_chars: int = 80,
        max_file_mb: int = DEFAULT_MAX_FILE_MB,
        state_dir: Optional[Path] = None,
        idle_cache_ttl_sec: int = DEFAULT_IDLE_CACHE_TTL_SEC,
        default_enable_t2s: bool = DEFAULT_ENABLE_T2S,
    ) -> None:
        self.scan_dir = scan_dir.resolve()
        self.quarantine_dir = quarantine_dir.resolve()
        self.state_dir = (state_dir or (self.quarantine_dir / ".dedup_state")).resolve()
        self.state_file = self.state_dir / "scan_state.json"
        self.groups_file = self.state_dir / "scan_groups_snapshot.json"
        self.history_jsonl_file = self.state_dir / "scan_history.jsonl"
        self.history_log_file = self.state_dir / "scan_history.log"
        self.fp_store = FingerprintStore(self.state_dir / "fingerprint_cache.sqlite3")

        self.default_containment = default_containment
        self.default_similarity = default_similarity
        self.default_min_chars = default_min_chars
        self.default_enable_t2s = bool(default_enable_t2s)
        self.max_file_bytes = max(1, int(max_file_mb)) * 1024 * 1024
        self.idle_cache_ttl_sec = max(0, int(idle_cache_ttl_sec))

        self._lock = threading.RLock()
        self._persist_lock = threading.Lock()

        # 扫描运行期时钟与控制信号
        self._active_mono_start: Optional[float] = None
        self._base_elapsed_offset: float = 0.0
        self._is_flushing_final: bool = False
        self._stop_requested: bool = False
        self._stop_reason: str = ""

        # 分组快照按需延迟加载与空闲卸载控制（避免无任务冷启动或长时间闲置时数万组摘要长驻内存）
        self._groups: List[DuplicateGroup] = []
        self._groups_loaded: bool = False
        self._last_groups_access_mono: float = time.monotonic()

        self._scan_state: Dict[str, Any] = {
            "version": APP_VERSION,
            "state": "idle",  # idle | running | completed | interrupted | error
            "state_label": "未开始",
            "scan_id": 0,
            "scan_mode": "full",  # full | resume
            "can_resume": False,
            "is_partial": False,
            "snapshot_seq": 0,
            "progress_pct": 0.0,
            "phase": "就绪，点击“开始扫描”检测重复小说",
            "processed": 0,
            "total": 0,
            "resumed_cached_files": 0,
            "newly_hashed_files": 0,
            "last_file": "",
            "last_phase": "",
            "started_at": None,
            "started_at_iso": None,
            "finished_at": None,
            "finished_at_iso": None,
            "last_snapshot_at": None,
            "interrupted_at": None,
            "interrupt_reason": None,
            "elapsed_sec": 0.0,
            "elapsed_display": "0s",
            "error": None,
            "params": {
                "containment_threshold": default_containment,
                "similarity_threshold": default_similarity,
                "min_effective_chars": default_min_chars,
                "max_file_mb": int(max_file_mb),
                "enable_t2s": bool(default_enable_t2s),
            },
            "summary": {
                "total_txt_files": 0,
                "total_txt_bytes": 0,
                "skipped_empty_or_short": 0,
                "skipped_oversize": 0,
                "failed_files": 0,
                "failed_file_samples": [],
                "exact_groups": 0,
                "similar_groups": 0,
                "total_groups": 0,
                "removable_files": 0,
                "removable_bytes": 0,
            },
        }

        # 安全隔离回收进度状态（支持批量移动实时进度条与六十进制真实耗时）
        self._cleanup_mono_start: Optional[float] = None
        self._cleanup_state: Dict[str, Any] = {
            "state": "idle",  # idle | running | completed | error
            "batch_id": "",
            "phase": "就绪",
            "processed": 0,
            "total": 0,
            "moved_count": 0,
            "moved_bytes": 0,
            "error_count": 0,
            "progress_pct": 0.0,
            "current_file": "",
            "elapsed_sec": 0.0,
            "elapsed_display": "0s",
            "errors": [],
        }
        self._last_cleanup_result: Dict[str, Any] = {}

        # 启动恢复持久化状态
        self._load_persisted_state()

    # ---------- 路径安全校验 ----------

    def _is_inside_quarantine(self, candidate: Path) -> bool:
        try:
            candidate.resolve().relative_to(self.quarantine_dir)
            return True
        except ValueError:
            return False

    def resolve_scan_rel_path(self, rel_path: str) -> Path:
        if not rel_path or "\x00" in rel_path:
            raise ValueError("非法的相对路径")
        normalized = Path(rel_path.replace("\\", "/"))
        if normalized.is_absolute() or ".." in normalized.parts:
            raise ValueError(f"禁止越界路径访问: {rel_path}")
        full_path = (self.scan_dir / normalized).resolve()
        try:
            full_path.relative_to(self.scan_dir)
        except ValueError as exc:
            raise ValueError(f"路径超出扫描根目录范围: {rel_path}") from exc
        if self._is_inside_quarantine(full_path):
            raise ValueError(f"禁止直接操作隔离区路径: {rel_path}")
        return full_path

    def resolve_quarantine_rel_path(self, q_rel_path: str) -> Path:
        if not q_rel_path or "\x00" in q_rel_path:
            raise ValueError("非法的隔离区路径")
        normalized = Path(q_rel_path.replace("\\", "/"))
        if normalized.is_absolute() or ".." in normalized.parts:
            raise ValueError(f"禁止越界路径访问: {q_rel_path}")
        full_path = (self.quarantine_dir / normalized).resolve()
        try:
            full_path.relative_to(self.quarantine_dir)
        except ValueError as exc:
            raise ValueError(f"路径超出隔离根目录范围: {q_rel_path}") from exc
        return full_path

    # ---------- 状态持久化、阶段快照与启动恢复 ----------

    @staticmethod
    def _deserialize_groups(raw_groups: List[Dict[str, Any]]) -> List[DuplicateGroup]:
        restored: List[DuplicateGroup] = []
        for g in raw_groups:
            if not isinstance(g, dict):
                continue
            raw_files = g.get("files") or []
            files_view: List[GroupFileView] = []
            for f in raw_files:
                if not isinstance(f, dict):
                    continue
                files_view.append(
                    GroupFileView(
                        rel_path=str(f.get("rel_path", "")),
                        filename=str(f.get("filename", "")),
                        size_bytes=int(f.get("size_bytes", 0)),
                        mtime_str=str(f.get("mtime_str", "")),
                        encoding=str(f.get("encoding", "UTF-8")),
                        has_decode_error=bool(f.get("has_decode_error", False)),
                        effective_chars=int(f.get("effective_chars", 0)),
                        exact_hash_short=str(f.get("exact_hash_short", "")),
                        is_recommended_keep=bool(f.get("is_recommended_keep", False)),
                        relation_type=str(f.get("relation_type", "similar")),
                        relation_label=str(f.get("relation_label", "")),
                        similarity=float(f.get("similarity", 0.0)),
                        containment=float(f.get("containment", 0.0)),
                        char_diff=int(f.get("char_diff", 0)),
                        head_preview=str(f.get("head_preview", "")),
                        tail_preview=str(f.get("tail_preview", "")),
                    )
                )
            if len(files_view) >= 2:
                restored.append(
                    DuplicateGroup(
                        group_id=int(g.get("group_id", len(restored) + 1)),
                        group_type=str(g.get("group_type", "similar")),
                        group_type_label=str(g.get("group_type_label", "高相似/包含组")),
                        keep_rel_path=str(g.get("keep_rel_path", files_view[0].rel_path)),
                        max_effective_chars=int(g.get("max_effective_chars", 0)),
                        removable_count=int(g.get("removable_count", len(files_view) - 1)),
                        removable_bytes=int(g.get("removable_bytes", 0)),
                        max_similarity=float(g.get("max_similarity", 0.0)),
                        files=files_view,
                    )
                )
        return restored

    def _persist_snapshot(self, save_groups: bool = False) -> None:
        """原子落盘当前扫描状态（及可选的阶段性/最终分组快照，使用零深拷贝 to_dict 与紧凑 JSON 降低内存尖峰）。"""
        with self._lock:
            self._scan_state["version"] = APP_VERSION
            state_copy = json.loads(json.dumps(self._scan_state, ensure_ascii=False))
            state_copy["elapsed_display"] = format_duration_sec(
                float(state_copy.get("elapsed_sec") or 0.0)
            )
            groups_payload: Optional[Dict[str, Any]] = None
            if save_groups:
                now_iso = datetime.now().isoformat(timespec="seconds")
                self._scan_state["last_snapshot_at"] = now_iso
                state_copy["last_snapshot_at"] = now_iso
                groups_payload = {
                    "version": APP_VERSION,
                    "scan_id": state_copy.get("scan_id", 0),
                    "is_partial": bool(state_copy.get("is_partial", False)),
                    "snapshot_seq": int(state_copy.get("snapshot_seq", 0)),
                    "snapshot_at": now_iso,
                    "processed": int(state_copy.get("processed", 0)),
                    "total": int(state_copy.get("total", 0)),
                    "progress_pct": float(state_copy.get("progress_pct", 0.0)),
                    "groups_count": len(self._groups),
                    "groups": [g.to_dict() for g in self._groups],
                }

        try:
            with self._persist_lock:
                self.state_dir.mkdir(parents=True, exist_ok=True)
                if groups_payload is not None:
                    _atomic_write_json(self.groups_file, groups_payload, compact=True)
                _atomic_write_json(self.state_file, state_copy, compact=False)
        except OSError as exc:
            sys.stderr.write(f"[WARN] 状态快照写入磁盘失败: {exc}\n")
            sys.stderr.flush()
        finally:
            groups_payload = None

    def _ensure_groups_loaded(self) -> None:
        """按需延迟加载磁盘上的分组结果快照；加载完立即释放临时 JSON 解析树。"""
        with self._lock:
            self._last_groups_access_mono = time.monotonic()
            if self._groups_loaded:
                return

        loaded_groups: List[DuplicateGroup] = []
        if self.groups_file.exists():
            try:
                with self._persist_lock:
                    raw_text = self.groups_file.read_text(encoding="utf-8")
                raw_g = json.loads(raw_text)
                del raw_text
                if isinstance(raw_g, dict):
                    raw_list = raw_g.get("groups") or []
                    loaded_groups = self._deserialize_groups(raw_list)
                    del raw_list
                del raw_g
            except Exception as exc:
                sys.stderr.write(f"[WARN] 按需加载分组快照失败: {exc}\n")

        with self._lock:
            if not self._groups_loaded:
                self._groups = loaded_groups
                self._groups_loaded = True
                self._last_groups_access_mono = time.monotonic()
        release_idle_memory()

    def maybe_evict_idle_cache(self, force: bool = False) -> bool:
        """
        空闲内存减负回收：
        当无扫描或隔离任务运行，且内存中的分组列表超过 idle_cache_ttl_sec 未被访问（或 force=True），
        且磁盘快照已安全落盘时，主动卸载内存中的 self._groups 并调用 malloc_trim 归还物理内存页。
        下次访问 /api/scan/results 时会自动透明重载，不影响任何功能。
        """
        evicted = False
        with self._lock:
            if (
                self._scan_state["state"] == "running"
                or self._cleanup_state["state"] == "running"
                or self._is_flushing_final
            ):
                return False
            if not self._groups_loaded:
                return False
            if not force:
                if self.idle_cache_ttl_sec <= 0:
                    return False
                if (time.monotonic() - self._last_groups_access_mono) < self.idle_cache_ttl_sec:
                    return False
            if self._groups and not self.groups_file.exists():
                # 安全兜底：仅在磁盘快照已存在时卸载内存副本
                return False
            self._groups = []
            self._groups_loaded = False
            evicted = True

        if evicted:
            release_idle_memory()
        return evicted

    def is_groups_cached_in_ram(self) -> bool:
        with self._lock:
            return self._groups_loaded

    def _record_scan_history(
        self, event: str, message: str, extra: Optional[Dict[str, Any]] = None
    ) -> None:
        now_iso = datetime.now().isoformat(timespec="seconds")
        with self._lock:
            st = dict(self._scan_state)
            groups_cnt = (
                len(self._groups)
                if self._groups_loaded
                else int(st.get("summary", {}).get("total_groups") or 0)
            )

        elapsed_sec = float(st.get("elapsed_sec") or 0.0)
        elapsed_disp = format_duration_sec(elapsed_sec)
        rec: Dict[str, Any] = {
            "timestamp": now_iso,
            "version": APP_VERSION,
            "event": event,
            "scan_id": st.get("scan_id", 0),
            "scan_mode": st.get("scan_mode", "full"),
            "state": st.get("state", "idle"),
            "processed": st.get("processed", 0),
            "total": st.get("total", 0),
            "resumed_cached_files": st.get("resumed_cached_files", 0),
            "newly_hashed_files": st.get("newly_hashed_files", 0),
            "progress_pct": st.get("progress_pct", 0.0),
            "elapsed_sec": round(elapsed_sec, 2),
            "elapsed_display": elapsed_disp,
            "groups_count": groups_cnt,
            "is_partial": bool(st.get("is_partial", False)),
            "last_file": st.get("last_file", ""),
            "interrupt_reason": st.get("interrupt_reason") or "",
            "message": message,
        }
        if extra:
            rec.update(extra)

        try:
            with self._persist_lock:
                self.state_dir.mkdir(parents=True, exist_ok=True)
                with self.history_jsonl_file.open("a", encoding="utf-8") as jf:
                    jf.write(json.dumps(rec, ensure_ascii=False) + "\n")
                with self.history_log_file.open("a", encoding="utf-8") as lf:
                    reason_str = f" | reason={rec['interrupt_reason']}" if rec["interrupt_reason"] else ""
                    last_f_str = f" | last_file={rec['last_file']}" if rec["last_file"] else ""
                    lf.write(
                        f"[{now_iso}] [{event}] scan#{rec['scan_id']}({rec['scan_mode']}) state={rec['state']} "
                        f"progress={rec['processed']}/{rec['total']} ({rec['progress_pct']}%) "
                        f"elapsed={elapsed_disp} groups={groups_cnt}{last_f_str}{reason_str} | {message}\n"
                    )
        except OSError as exc:
            sys.stderr.write(f"[WARN] 写入扫描运行历史日志失败: {exc}\n")
            sys.stderr.flush()

    def _load_persisted_state(self) -> None:
        """
        冷启动轻量状态恢复：
        默认仅读取 ~1KB 的 scan_state.json，不把可能数十 MB 的 scan_groups_snapshot.json 提前塞进内存，
        使容器启动后无任务时的冷启动基线内存稳定维持在 ~25MB 左右；分组数据待访问接口时按需延迟加载。
        """
        cached_fp_count = self.fp_store.count_cached()

        if not self.state_file.exists():
            with self._lock:
                self._groups = []
                self._groups_loaded = not self.groups_file.exists()
                self._scan_state["can_resume"] = cached_fp_count > 0
            return

        try:
            saved_state = json.loads(self.state_file.read_text(encoding="utf-8"))
            if not isinstance(saved_state, dict):
                return
        except Exception as exc:
            sys.stderr.write(f"[WARN] 读取扫描状态文件失败: {exc}\n")
            return

        was_running = saved_state.get("state") == "running"
        now_iso = datetime.now().isoformat(timespec="seconds")

        # 仅当检测到上次异常停在 running 时，临时解析一次分组快照核准 summary 统计，随后立即卸载释放内存
        recovered_groups_cnt = 0
        recovered_snap_seq = 0
        exact_cnt: Optional[int] = None
        sim_cnt: Optional[int] = None
        rem_files: Optional[int] = None
        rem_bytes: Optional[int] = None

        if was_running and self.groups_file.exists():
            try:
                raw_g = json.loads(self.groups_file.read_text(encoding="utf-8"))
                if isinstance(raw_g, dict):
                    recovered_snap_seq = int(raw_g.get("snapshot_seq") or 0)
                    tmp_groups = self._deserialize_groups(raw_g.get("groups") or [])
                    recovered_groups_cnt = len(tmp_groups)
                    exact_cnt = sum(1 for g in tmp_groups if g.group_type == "exact")
                    sim_cnt = sum(1 for g in tmp_groups if g.group_type == "similar")
                    rem_files = sum(g.removable_count for g in tmp_groups)
                    rem_bytes = sum(g.removable_bytes for g in tmp_groups)
                    del tmp_groups
                del raw_g
            except Exception as exc:
                sys.stderr.write(f"[WARN] 启动核对分组快照失败: {exc}\n")

        with self._lock:
            self._groups = []
            self._groups_loaded = not self.groups_file.exists()
            for k, v in saved_state.items():
                if k == "summary" and isinstance(v, dict):
                    self._scan_state["summary"].update(v)
                elif k == "params" and isinstance(v, dict):
                    self._scan_state["params"].update(v)
                else:
                    self._scan_state[k] = v

            self._scan_state["version"] = APP_VERSION
            elapsed_sec = float(self._scan_state.get("elapsed_sec") or 0.0)
            self._scan_state["elapsed_display"] = format_duration_sec(elapsed_sec)

            if was_running:
                if exact_cnt is not None:
                    summary = self._scan_state["summary"]
                    summary["exact_groups"] = exact_cnt
                    summary["similar_groups"] = sim_cnt or 0
                    summary["total_groups"] = recovered_groups_cnt
                    summary["removable_files"] = rem_files or 0
                    summary["removable_bytes"] = rem_bytes or 0
                else:
                    recovered_groups_cnt = int(
                        self._scan_state["summary"].get("total_groups") or 0
                    )

                proc = int(self._scan_state.get("processed") or 0)
                tot = int(self._scan_state.get("total") or 0)
                pct = float(self._scan_state.get("progress_pct") or 0.0)
                prev_phase = str(self._scan_state.get("phase") or "")
                reason = (
                    "检测到上次扫描处于“运行中”但服务进程已重启或异常退出（如容器重启、宿主机关机或内存超限），"
                    "已自动恢复中断前落盘的进度、指纹缓存与分组快照，可直接点击“接着断点继续扫描”。"
                )
                self._scan_state.update(
                    {
                        "state": "interrupted",
                        "state_label": "已中断/未完成",
                        "is_partial": True,
                        "last_phase": prev_phase,
                        "interrupted_at": now_iso,
                        "finished_at": time.time(),
                        "finished_at_iso": now_iso,
                        "interrupt_reason": reason,
                        "phase": (
                            f"上次扫描已中断/未完成（停留在 {proc}/{tot} · {pct:.1f}%，"
                            f"已恢复 {recovered_groups_cnt} 组阶段性结果，支持断点续扫）"
                        ),
                    }
                )
                if recovered_snap_seq and not self._scan_state.get("snapshot_seq"):
                    self._scan_state["snapshot_seq"] = recovered_snap_seq

            cur_state = self._scan_state.get("state")
            self._scan_state["can_resume"] = bool(
                cached_fp_count > 0 or cur_state in ("interrupted", "error")
            )

        if was_running:
            self._persist_snapshot(save_groups=False)
            self._record_scan_history(
                "STARTUP_RECOVERED_INTERRUPTED",
                f"服务启动自动收敛未完成扫描，已缓存指纹 {cached_fp_count} 条，恢复 {recovered_groups_cnt} 组阶段性结果",
            )
        release_idle_memory()

    def request_stop(self, reason: str = "用户手动停止扫描") -> Tuple[bool, str]:
        with self._lock:
            if self._scan_state["state"] != "running":
                return False, "当前没有正在运行的扫描任务"
            self._stop_requested = True
            self._stop_reason = reason
            self._scan_state["phase"] = f"正在安全停止并保存断点与阶段性结果（{reason}）…"
        return True, "已发送停止信号，正在落盘断点指纹与当前已发现的重复组"

    def list_scan_history(self, limit: int = 100) -> List[Dict[str, Any]]:
        if not self.history_jsonl_file.exists():
            return []
        records: List[Dict[str, Any]] = []
        try:
            lines = self.history_jsonl_file.read_text(
                encoding="utf-8", errors="replace"
            ).splitlines()
            for ln in reversed(lines):
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    records.append(json.loads(ln))
                except json.JSONDecodeError:
                    continue
                if len(records) >= limit:
                    break
        except OSError:
            return []
        return records

    # ---------- 文件解析与推荐保留项排序 ----------

    def _compute_file_fingerprint(
        self,
        full_path: Path,
        rel_path: str,
        st: os.stat_result,
        enable_t2s: bool = True,
    ) -> Tuple[SlimEntry, Tuple[Any, ...]]:
        """
        读取并清洗单个新/变更文件（绝不修改原文件）：
        - 首尾摘要预览 (head_preview / tail_preview) 保留文件原始简繁字形供人工核对；
        - 当 enable_t2s=True 时，对去空白正文与核心书名先做离线繁转简归一化，再计算 SHA-256 exact_hash 与 BLAKE2b 切块指纹。
        """
        raw = full_path.read_bytes()
        decoded, encoding, has_err = decode_txt_bytes(raw)
        del raw

        cleaned = strip_discuz_and_noise(decoded)
        del decoded

        head_preview, tail_preview = make_readable_excerpt(
            cleaned, limit=PREVIEW_EXCERPT_LIMIT
        )
        compact = ALL_WHITESPACE_RE.sub("", cleaned)
        del cleaned

        effective_chars = len(compact)
        norm_compact = normalize_trad_to_simp(compact) if (enable_t2s and effective_chars > 0) else compact
        del compact

        exact_hash = (
            hashlib.sha256(norm_compact.encode("utf-8")).hexdigest()
            if effective_chars > 0
            else ""
        )

        pure_text = NON_PURE_CHAR_RE.sub("", norm_compact).lower()
        del norm_compact

        pure_chars = len(pure_text)
        chunk_hashes, hash_mask = extract_deterministic_cdc_hashes(pure_text)
        del pure_text

        core_title = extract_core_title(full_path.stem, enable_t2s=enable_t2s)
        flags = _compute_entry_flags(full_path.name, encoding, has_err)

        slim = SlimEntry(
            rel_path=rel_path,
            size_bytes=st.st_size,
            mtime=st.st_mtime,
            flags=flags,
            effective_chars=effective_chars,
            pure_chars=pure_chars,
            exact_hash=exact_hash,
            core_title=core_title,
            hash_mask=hash_mask,
            chunk_hashes=chunk_hashes,
        )
        db_row = (
            rel_path,
            st.st_size,
            st.st_mtime,
            st.st_mtime_ns,
            encoding,
            1 if has_err else 0,
            effective_chars,
            pure_chars,
            exact_hash,
            core_title,
            hash_mask,
            chunk_hashes.tobytes(),
            head_preview,
            tail_preview,
        )
        return slim, db_row

    def _load_pure_text_on_demand(self, rel_path: str, enable_t2s: bool = True) -> str:
        try:
            full_path = self.resolve_scan_rel_path(rel_path)
            st = full_path.lstat()
            if not stat.S_ISREG(st.st_mode) or st.st_size > min(self.max_file_bytes, 16 * 1024 * 1024):
                return ""
            raw = full_path.read_bytes()
        except Exception:
            return ""
        decoded, _, _ = decode_txt_bytes(raw)
        del raw
        cleaned = strip_discuz_and_noise(decoded)
        del decoded
        if enable_t2s:
            cleaned = normalize_trad_to_simp(cleaned)
        pure = NON_PURE_CHAR_RE.sub("", cleaned).lower()
        del cleaned
        return pure

    @staticmethod
    def _keeper_sort_key(entry: SlimEntry) -> Tuple[Any, ...]:
        """推荐保留优先级：有效字数最多 -> 无乱码 -> UTF-8 -> 无副本后缀 -> 层级更浅 -> 修改时间更新。"""
        no_err = 0 if (entry.flags & FLAG_HAS_DECODE_ERR) else 1
        is_utf8 = 1 if (entry.flags & FLAG_IS_UTF8) else 0
        is_clean_name = 1 if (entry.flags & FLAG_IS_CLEAN_NAME) else 0
        depth = entry.rel_path.count("/")
        return (
            entry.effective_chars,
            no_err,
            is_utf8,
            is_clean_name,
            -depth,
            entry.mtime,
        )

    @classmethod
    def pick_best_keeper(cls, entries: List[SlimEntry]) -> SlimEntry:
        by_path = sorted(entries, key=lambda e: e.rel_path)
        by_rank = sorted(by_path, key=cls._keeper_sort_key, reverse=True)
        return by_rank[0]

    # ---------- 相似度与包含度评估 ----------

    @staticmethod
    def _compare_pair(
        a: SlimEntry,
        b: SlimEntry,
        get_pure_text_fn: Any,
        containment_threshold: float,
    ) -> Tuple[float, float]:
        if a.exact_hash and a.exact_hash == b.exact_hash:
            return 1.0, 1.0

        shorter, longer = (a, b) if a.pure_chars <= b.pure_chars else (b, a)
        if shorter.pure_chars == 0 or longer.pure_chars == 0:
            return 0.0, 0.0

        hs, hl = shorter.chunk_hashes, longer.chunk_hashes
        joint_mask = shorter.hash_mask | longer.hash_mask
        inter = 0
        if not hs or not hl:
            chunk_contain = 0.0
            chunk_dice = 0.0
            hs_effective_len = 0
        elif joint_mask == 0:
            hs_set = set(hs)
            hs_effective_len = len(hs_set)
            inter = len(hs_set.intersection(hl))
            chunk_contain = inter / hs_effective_len
            chunk_dice = (2.0 * inter) / (hs_effective_len + len(hl))
        else:
            hs_set = {h for h in hs if (h & joint_mask) == 0}
            hs_effective_len = len(hs_set)
            if hs_effective_len == 0:
                chunk_contain = 0.0
                chunk_dice = 0.0
            else:
                hl_count = 0
                inter = 0
                for h in hl:
                    if (h & joint_mask) == 0:
                        hl_count += 1
                        if h in hs_set:
                            inter += 1
                chunk_contain = inter / hs_effective_len
                chunk_dice = (
                    (2.0 * inter) / (hs_effective_len + hl_count)
                    if (hs_effective_len + hl_count) > 0
                    else 0.0
                )

        within_probe_size = (
            longer.size_bytes <= 16 * 1024 * 1024
            and shorter.size_bytes <= 16 * 1024 * 1024
        )
        # 当 CDC 切块仅有极少首尾边界块（<=3块）因截断未对齐时，复核短版纯净文本是否 100% 完整作为子串包含于长版中
        near_full_boundary = (
            hs_effective_len > 0
            and chunk_contain < 1.0
            and (hs_effective_len - inter) <= 3
        )
        # 短篇（有效块 < 24）或临界相似度区间按需加载探针复核
        need_probe = within_probe_size and (
            hs_effective_len < 24
            or (0.35 <= chunk_contain < min(1.0, containment_threshold + 0.05))
            or near_full_boundary
        )

        probe_contain = 0.0
        if need_probe:
            shorter_pure = get_pure_text_fn(shorter.rel_path)
            if shorter_pure:
                longer_pure = get_pure_text_fn(longer.rel_path)
                if longer_pure:
                    if shorter_pure in longer_pure:
                        probe_contain = 1.0
                    elif not near_full_boundary:
                        probes = extract_probes_from_pure(shorter_pure)
                        if probes:
                            hits = sum(1 for p in probes if p in longer_pure)
                            probe_contain = hits / len(probes)

        containment = max(chunk_contain, probe_contain)
        derived_dice = (
            (2.0 * containment * shorter.pure_chars)
            / (shorter.pure_chars + longer.pure_chars)
        )
        similarity = min(1.0, max(chunk_dice, derived_dice))
        return similarity, containment

    @staticmethod
    def _is_duplicate_pair(
        shorter_chars: int,
        similarity: float,
        containment: float,
        containment_threshold: float,
        similarity_threshold: float,
    ) -> bool:
        if similarity >= similarity_threshold:
            return True
        eff_contain_thresh = (
            max(containment_threshold, 0.88)
            if shorter_chars < 400
            else containment_threshold
        )
        return containment >= eff_contain_thresh

    # ---------- 后台扫描与断点续传主流程 ----------

    def start_scan_async(
        self,
        containment_threshold: Optional[float] = None,
        similarity_threshold: Optional[float] = None,
        min_effective_chars: Optional[int] = None,
        resume: bool = False,
        enable_t2s: Optional[bool] = None,
    ) -> Tuple[bool, str]:
        """启动扫描（resume=True 为断点续传模式，enable_t2s 控制是否开启离线繁简归一化查重）。"""
        if resume:
            self._ensure_groups_loaded()

        with self._lock:
            if self._scan_state["state"] == "running":
                return False, "扫描任务正在进行中，请稍候"
            if self._cleanup_state["state"] == "running":
                return False, "正在执行安全隔离移动，请等待移动完成后再开始扫描"

            c_thresh = (
                float(containment_threshold)
                if containment_threshold is not None
                else float(self._scan_state["params"].get("containment_threshold", self.default_containment))
            )
            s_thresh = (
                float(similarity_threshold)
                if similarity_threshold is not None
                else float(self._scan_state["params"].get("similarity_threshold", self.default_similarity))
            )
            min_chars = (
                int(min_effective_chars)
                if min_effective_chars is not None
                else int(self._scan_state["params"].get("min_effective_chars", self.default_min_chars))
            )
            prev_t2s = _parse_bool_flag(
                self._scan_state["params"].get("enable_t2s"), self.default_enable_t2s
            )
            use_t2s = _parse_bool_flag(enable_t2s, prev_t2s)

            c_thresh = min(0.99, max(0.50, c_thresh))
            s_thresh = min(0.99, max(0.50, s_thresh))
            min_chars = max(10, min(5000, min_chars))

            now_ts = time.time()
            now_iso = datetime.now().isoformat(timespec="seconds")
            prev_state = self._scan_state.get("state")
            # 若切换了简繁通配开关，则缓存指纹模式发生变化，耗时从 0 重新起算
            same_t2s_mode = (use_t2s == prev_t2s)
            prev_elapsed = (
                float(self._scan_state.get("elapsed_sec") or 0.0)
                if (resume and same_t2s_mode and prev_state in ("interrupted", "error"))
                else 0.0
            )
            scan_id = int(self._scan_state.get("scan_id") or 0) + 1
            mode_str = "resume" if (resume and same_t2s_mode) else "full"

            self._stop_requested = False
            self._stop_reason = ""
            self._base_elapsed_offset = prev_elapsed
            self._active_mono_start = time.monotonic()
            if not (resume and same_t2s_mode):
                self._groups = []
                self._groups_loaded = True
            self._last_groups_access_mono = time.monotonic()

            self._scan_state.update(
                {
                    "version": APP_VERSION,
                    "state": "running",
                    "state_label": "断点续扫运行中" if mode_str == "resume" else "全量扫描运行中",
                    "scan_id": scan_id,
                    "scan_mode": mode_str,
                    "is_partial": bool(mode_str == "resume" and self._groups),
                    "snapshot_seq": int(self._scan_state.get("snapshot_seq") or 0) if mode_str == "resume" else 0,
                    "progress_pct": 0.0,
                    "phase": (
                        "正在校验目录与断点缓存清单…"
                        if mode_str == "resume"
                        else "正在清空旧缓存并遍历目录收集 .txt 文件…"
                    ),
                    "processed": 0,
                    "total": 0,
                    "resumed_cached_files": 0,
                    "newly_hashed_files": 0,
                    "last_file": "",
                    "last_phase": "目录与断点一致性校验" if mode_str == "resume" else "目录遍历",
                    "started_at": now_ts,
                    "started_at_iso": now_iso,
                    "finished_at": None,
                    "finished_at_iso": None,
                    "interrupted_at": None,
                    "interrupt_reason": None,
                    "elapsed_sec": round(prev_elapsed, 2),
                    "elapsed_display": format_duration_sec(prev_elapsed),
                    "error": None,
                    "params": {
                        "containment_threshold": round(c_thresh, 3),
                        "similarity_threshold": round(s_thresh, 3),
                        "min_effective_chars": min_chars,
                        "max_file_mb": self.max_file_bytes // (1024 * 1024),
                        "enable_t2s": use_t2s,
                    },
                }
            )
            if mode_str != "resume":
                self._scan_state["summary"] = {
                    "total_txt_files": 0,
                    "total_txt_bytes": 0,
                    "skipped_empty_or_short": 0,
                    "skipped_oversize": 0,
                    "failed_files": 0,
                    "failed_file_samples": [],
                    "exact_groups": 0,
                    "similar_groups": 0,
                    "total_groups": 0,
                    "removable_files": 0,
                    "removable_bytes": 0,
                }

        effective_resume = (mode_str == "resume")
        self._persist_snapshot(save_groups=not effective_resume)
        t2s_label = "开启" if use_t2s else "关闭"
        self._record_scan_history(
            "SCAN_RESUMED" if effective_resume else "SCAN_STARTED",
            f"{'接着断点继续扫描' if effective_resume else '启动重新全量扫描'} (包含度>={c_thresh:.0%}, 相似度>={s_thresh:.0%}, 最小字数={min_chars}, 简繁通配={t2s_label})",
        )

        worker = threading.Thread(
            target=self._run_scan_blocking,
            args=(scan_id, c_thresh, s_thresh, min_chars, effective_resume, use_t2s),
            daemon=True,
            name=f"novel-scan-{scan_id}",
        )
        worker.start()
        return True, ("已启动断点续扫" if effective_resume else "已启动全量扫描")

    def run_scan_sync(
        self,
        containment_threshold: Optional[float] = None,
        similarity_threshold: Optional[float] = None,
        min_effective_chars: Optional[int] = None,
        resume: bool = False,
        enable_t2s: Optional[bool] = None,
    ) -> Dict[str, Any]:
        ok, msg = self.start_scan_async(
            containment_threshold=containment_threshold,
            similarity_threshold=similarity_threshold,
            min_effective_chars=min_effective_chars,
            resume=resume,
            enable_t2s=enable_t2s,
        )
        if not ok:
            raise RuntimeError(msg)
        while True:
            st = self.get_status()
            if st["state"] != "running":
                return st
            time.sleep(0.02)

    def _discover_txt_files(self) -> List[Tuple[Path, str]]:
        if not self.scan_dir.exists():
            return []

        def _on_walk_error(err: OSError) -> None:
            sys.stderr.write(f"[WARN] 遍历子目录跳过异常路径: {err}\n")
            sys.stderr.flush()

        found: List[Tuple[Path, str]] = []
        for root, dirs, files in os.walk(
            self.scan_dir, topdown=True, onerror=_on_walk_error, followlinks=False
        ):
            if self._stop_requested:
                break
            root_path = Path(root)
            filtered_dirs: List[str] = []
            for d in dirs:
                if d.startswith(".") or d in (
                    "@eaDir",
                    "#recycle",
                    "$RECYCLE.BIN",
                    "__pycache__",
                    "@Recycle",
                    ".zos",
                ):
                    continue
                sub = root_path / d
                try:
                    if sub.is_symlink() or self._is_inside_quarantine(sub):
                        continue
                except OSError:
                    continue
                filtered_dirs.append(d)
            dirs[:] = sorted(filtered_dirs)

            for fname in sorted(files):
                if not fname.lower().endswith(".txt") or fname.startswith("._"):
                    continue
                fpath = root_path / fname
                try:
                    if fpath.is_symlink() or self._is_inside_quarantine(fpath):
                        continue
                    rel = fpath.relative_to(self.scan_dir).as_posix()
                    found.append((fpath, rel))
                except OSError:
                    continue
        return found

    def _update_summary_locked(
        self,
        groups: List[DuplicateGroup],
        scanned_count: int,
        total_bytes: int,
        skipped_short: int,
        skipped_oversize: int,
        failed_files: int,
        failed_samples: List[str],
    ) -> None:
        self._scan_state["summary"] = {
            "total_txt_files": scanned_count,
            "total_txt_bytes": total_bytes,
            "skipped_empty_or_short": skipped_short,
            "skipped_oversize": skipped_oversize,
            "failed_files": failed_files,
            "failed_file_samples": list(failed_samples),
            "exact_groups": sum(1 for g in groups if g.group_type == "exact"),
            "similar_groups": sum(1 for g in groups if g.group_type == "similar"),
            "total_groups": len(groups),
            "removable_files": sum(g.removable_count for g in groups),
            "removable_bytes": sum(g.removable_bytes for g in groups),
        }

    def _build_incremental_exact_groups(
        self,
        by_exact_hash: Dict[str, List[SlimEntry]],
        dup_exact_hashes: Set[str],
    ) -> List[DuplicateGroup]:
        """
        O(D) 零重算构建当前已发现的精确重复组（用于 10 万+ 文件扫描期间的轻量阶段快照，完全不触发 O(N^2) 滚雪球模糊聚类）。
        """
        if not dup_exact_hashes:
            return []
        rel_needed: List[str] = []
        clusters: List[List[SlimEntry]] = []
        for h in dup_exact_hashes:
            bucket = by_exact_hash.get(h)
            if bucket and len(bucket) >= 2:
                clusters.append(list(bucket))
                for e in bucket:
                    rel_needed.append(e.rel_path)

        display_meta = self.fp_store.fetch_display_meta(rel_needed)
        groups: List[DuplicateGroup] = []
        for cluster in clusters:
            groups.append(
                self._build_group_view(
                    group_id=0,
                    files_cluster=cluster,
                    display_meta=display_meta,
                    get_pure_text_fn=lambda _r: "",
                    containment_threshold=self.default_containment,
                )
            )
        groups.sort(key=lambda g: (g.removable_bytes, g.max_effective_chars), reverse=True)
        for idx, g in enumerate(groups, start=1):
            g.group_id = idx
        return groups

    def _current_elapsed(self, t0_mono: float) -> float:
        return round(self._base_elapsed_offset + (time.monotonic() - t0_mono), 2)

    def _run_scan_blocking(
        self,
        scan_id: int,
        containment_threshold: float,
        similarity_threshold: float,
        min_effective_chars: int,
        resume: bool,
        enable_t2s: bool = True,
    ) -> None:
        t0_mono = self._active_mono_start or time.monotonic()

        # O(1) 增量精确哈希桶（同哈希第 2+ 个副本自动清空 chunk_hashes，大幅省内存）
        by_exact_hash: Dict[str, List[SlimEntry]] = defaultdict(list)
        dup_exact_hashes: Set[str] = set()
        sqlite_pending_rows: List[Tuple[Any, ...]] = []

        total_files = 0
        processed_idx = 0
        resumed_cached = 0
        newly_hashed = 0
        scanned_valid_count = 0
        skipped_empty = 0
        skipped_oversize = 0
        failed_files = 0
        failed_samples: List[str] = []
        total_bytes = 0
        last_rel = ""

        def _flush_sqlite_pending() -> None:
            if sqlite_pending_rows:
                self.fp_store.upsert_batch(sqlite_pending_rows)
                sqlite_pending_rows.clear()

        def _register_slim_entry(entry: SlimEntry) -> None:
            nonlocal scanned_valid_count, total_bytes, skipped_empty
            scanned_valid_count += 1
            total_bytes += entry.size_bytes
            if entry.effective_chars <= 0 or not entry.exact_hash:
                skipped_empty += 1
                entry.chunk_hashes = EMPTY_UINT64_ARRAY
                return
            bucket = by_exact_hash[entry.exact_hash]
            if bucket:
                # 已有同 SHA-256 文本在桶中，后续完全相同副本无需重复携带切块数组驻留内存
                if bucket[0].chunk_hashes:
                    entry.chunk_hashes = EMPTY_UINT64_ARRAY
                bucket.append(entry)
                dup_exact_hashes.add(entry.exact_hash)
            else:
                bucket.append(entry)

        def _finalize_interruption(
            reason: str,
            err_detail: Optional[str] = None,
            event_code: str = "SCAN_INTERRUPTED",
        ) -> None:
            try:
                _flush_sqlite_pending()
            except Exception:
                pass

            # 中断收尾时：若唯一哈希数在轻量规模 (<= 25,000) 内，执行一次完整模糊+精确聚类保留全部分组；
            # 若为十万级超大书库中途中断，则直接用 O(1) 增量精确组极速落盘，避免中断退出时卡顿超时。
            if scanned_valid_count >= 2:
                try:
                    if len(by_exact_hash) <= 25000 and event_code != "SCAN_ERROR_INTERRUPTED":
                        partial_groups, partial_skipped = self._cluster_from_hash_buckets(
                            by_exact_hash=by_exact_hash,
                            skipped_empty=skipped_empty,
                            containment_threshold=containment_threshold,
                            similarity_threshold=similarity_threshold,
                            min_effective_chars=min_effective_chars,
                            enable_t2s=enable_t2s,
                        )
                    else:
                        partial_groups = self._build_incremental_exact_groups(
                            by_exact_hash, dup_exact_hashes
                        )
                        partial_skipped = skipped_empty
                    with self._lock:
                        if partial_groups or not self._groups:
                            self._groups = partial_groups
                        self._groups_loaded = True
                        self._last_groups_access_mono = time.monotonic()
                        self._scan_state["snapshot_seq"] = int(self._scan_state.get("snapshot_seq") or 0) + 1
                        self._update_summary_locked(
                            self._groups,
                            scanned_valid_count,
                            total_bytes,
                            partial_skipped,
                            skipped_oversize,
                            failed_files,
                            failed_samples,
                        )
                except Exception:
                    pass

            elapsed = self._current_elapsed(t0_mono)
            now_iso = datetime.now().isoformat(timespec="seconds")
            with self._lock:
                self._is_flushing_final = True
                self._active_mono_start = None
                cur_groups_cnt = len(self._groups)
                pct = (
                    round((processed_idx / total_files) * 95.0, 1)
                    if total_files > 0
                    else float(self._scan_state.get("progress_pct") or 0.0)
                )
                prev_phase = str(self._scan_state.get("phase") or "")
                self._scan_state.update(
                    {
                        "state": "interrupted",
                        "state_label": "已中断/未完成",
                        "can_resume": True,
                        "is_partial": True,
                        "processed": processed_idx,
                        "total": total_files,
                        "resumed_cached_files": resumed_cached,
                        "newly_hashed_files": newly_hashed,
                        "progress_pct": pct,
                        "last_file": last_rel,
                        "last_phase": prev_phase,
                        "finished_at": time.time(),
                        "finished_at_iso": now_iso,
                        "interrupted_at": now_iso,
                        "interrupt_reason": reason,
                        "elapsed_sec": elapsed,
                        "elapsed_display": format_duration_sec(elapsed),
                        "error": err_detail,
                        "phase": (
                            f"扫描已中断/未完成（停留在 {processed_idx}/{total_files} · {pct:.1f}%，"
                            f"累计耗时 {format_duration_sec(elapsed)}，已保留 {cur_groups_cnt} 组结果，可断点续扫）"
                        ),
                    }
                )
            try:
                self._persist_snapshot(save_groups=True)
                self._record_scan_history(
                    event_code,
                    f"扫描中断于 {processed_idx}/{total_files} ({pct:.1f}%)，复用缓存 {resumed_cached}，新算 {newly_hashed}，保留 {len(self._groups)} 组结果",
                )
            finally:
                with self._lock:
                    self._is_flushing_final = False
            by_exact_hash.clear()
            self.fp_store.checkpoint_wal()
            release_idle_memory()

        try:
            mode_reset = self.fp_store.ensure_t2s_mode(enable_t2s)
            if not resume:
                self.fp_store.clear_all()
                self.fp_store.ensure_t2s_mode(enable_t2s)
                cached_stat_map: Dict[str, Tuple[int, int]] = {}
            elif mode_reset:
                cached_stat_map = {}
            else:
                cached_stat_map = self.fp_store.load_stat_index()

            txt_files = self._discover_txt_files()
            if self._stop_requested:
                _finalize_interruption(self._stop_reason or "目录遍历阶段收到停止请求")
                return

            total_files = len(txt_files)
            disk_rel_set: Set[str] = {rel for _, rel in txt_files}

            # 续扫一致性清理：若缓存中存在已被移入隔离区或从磁盘删除的历史文件，立即从 SQLite 剔除，绝不误算回来
            if cached_stat_map:
                removed_from_disk = [r for r in cached_stat_map if r not in disk_rel_set]
                if removed_from_disk:
                    self.fp_store.delete_paths(removed_from_disk)
                    for r in removed_from_disk:
                        cached_stat_map.pop(r, None)
            del disk_rel_set

            with self._lock:
                self._scan_state["total"] = total_files
                self._scan_state["last_phase"] = "指纹提取与断点校验"
                self._scan_state["phase"] = f"正在扫描与提取指纹 (0/{total_files})…"
            self._persist_snapshot(save_groups=False)

            last_sqlite_commit_mono = time.monotonic()
            last_state_flush_mono = time.monotonic()
            last_stage_snap_mono = time.monotonic()
            last_stage_snap_idx = 0

            # 为续扫提速：分块预筛命中缓存的未变更文件，单批从 SQLite 载入 SlimEntry
            CHUNK_STEP = 400
            for chunk_start in range(0, total_files, CHUNK_STEP):
                if self._stop_requested:
                    _finalize_interruption(self._stop_reason or "用户或系统请求停止扫描")
                    return

                batch_slice = txt_files[chunk_start : chunk_start + CHUNK_STEP]
                hit_rels: List[str] = []
                to_process: List[Tuple[int, Path, str, Optional[os.stat_result], bool]] = []

                for offset, (fpath, rel) in enumerate(batch_slice, start=chunk_start + 1):
                    try:
                        st = fpath.lstat()
                        if not stat.S_ISREG(st.st_mode):
                            to_process.append((offset, fpath, rel, None, False))
                            continue
                        cached_st = cached_stat_map.get(rel)
                        if cached_st is not None and cached_st[0] == st.st_size and cached_st[1] == st.st_mtime_ns:
                            hit_rels.append(rel)
                            to_process.append((offset, fpath, rel, st, True))
                        else:
                            to_process.append((offset, fpath, rel, st, False))
                    except Exception as stat_exc:
                        failed_files += 1
                        err_msg = f"{rel} ({type(stat_exc).__name__}: {stat_exc})"
                        if len(failed_samples) < 30:
                            failed_samples.append(err_msg)
                        to_process.append((offset, fpath, rel, None, False))

                restored_map = (
                    self.fp_store.load_slim_entries_batch(hit_rels) if hit_rels else {}
                )

                for idx, fpath, rel, st, is_cache_hit in to_process:
                    if self._stop_requested:
                        _finalize_interruption(self._stop_reason or "用户或系统请求停止扫描")
                        return

                    if is_cache_hit and rel in restored_map:
                        _register_slim_entry(restored_map[rel])
                        resumed_cached += 1
                    elif st is not None:
                        if st.st_size > self.max_file_bytes:
                            skipped_oversize += 1
                            sys.stdout.write(
                                f"[WARN] 跳过超大 .txt 文件 (>{self.max_file_bytes // (1024 * 1024)}MB): {rel}\n"
                            )
                            sys.stdout.flush()
                        else:
                            try:
                                slim_entry, db_row = self._compute_file_fingerprint(
                                    fpath, rel, st, enable_t2s=enable_t2s
                                )
                                _register_slim_entry(slim_entry)
                                sqlite_pending_rows.append(db_row)
                                newly_hashed += 1
                            except Exception as file_exc:
                                failed_files += 1
                                err_msg = f"{rel} ({type(file_exc).__name__}: {file_exc})"
                                if len(failed_samples) < 30:
                                    failed_samples.append(err_msg)
                                sys.stderr.write(f"[WARN] 读取或解析文件失败，已安全跳过: {err_msg}\n")
                                sys.stderr.flush()

                    processed_idx = idx
                    last_rel = rel
                    now_mono = time.monotonic()
                    elapsed_now = self._current_elapsed(t0_mono)
                    pct_now = round((idx / total_files) * 94.0, 1) if total_files > 0 else 0.0

                    # 内存状态更新（纯内存操作，零磁盘 I/O）
                    if idx % 5 == 0 or idx == total_files:
                        mode_hint = (
                            f" [续扫跳过 {resumed_cached:,} / 新算 {newly_hashed:,}]"
                            if resume and resumed_cached > 0
                            else ""
                        )
                        with self._lock:
                            self._scan_state["processed"] = idx
                            self._scan_state["resumed_cached_files"] = resumed_cached
                            self._scan_state["newly_hashed_files"] = newly_hashed
                            self._scan_state["last_file"] = rel
                            self._scan_state["progress_pct"] = pct_now
                            self._scan_state["elapsed_sec"] = elapsed_now
                            self._scan_state["elapsed_display"] = format_duration_sec(elapsed_now)
                            self._scan_state["phase"] = (
                                f"正在扫描与提取指纹 ({idx:,}/{total_files:,}){mode_hint}…"
                            )
                            self._scan_state["summary"]["total_txt_files"] = scanned_valid_count
                            self._scan_state["summary"]["total_txt_bytes"] = total_bytes
                            self._scan_state["summary"]["skipped_oversize"] = skipped_oversize
                            self._scan_state["summary"]["failed_files"] = failed_files
                            self._scan_state["summary"]["failed_file_samples"] = list(failed_samples)

                    # 1) SQLite 批量提交（满 500 个新算文件 或 满 15 秒才落盘一次）
                    if len(sqlite_pending_rows) >= SQLITE_BATCH_FILES or (
                        sqlite_pending_rows
                        and (now_mono - last_sqlite_commit_mono) >= SQLITE_BATCH_INTERVAL_SEC
                    ):
                        _flush_sqlite_pending()
                        last_sqlite_commit_mono = time.monotonic()

                    # 2) 宽间隔轻量阶段快照（仅增量输出 O(1) 精确重复组，彻底消除滚雪球重算）
                    if (
                        idx < total_files
                        and dup_exact_hashes
                        and (idx - last_stage_snap_idx) >= STAGE_SNAPSHOT_FILES
                        and (now_mono - last_stage_snap_mono) >= STAGE_SNAPSHOT_INTERVAL_SEC
                    ):
                        _flush_sqlite_pending()
                        stage_groups = self._build_incremental_exact_groups(
                            by_exact_hash, dup_exact_hashes
                        )
                        with self._lock:
                            self._groups = stage_groups
                            self._groups_loaded = True
                            self._last_groups_access_mono = time.monotonic()
                            self._scan_state["is_partial"] = True
                            self._scan_state["can_resume"] = True
                            self._scan_state["snapshot_seq"] = int(self._scan_state.get("snapshot_seq") or 0) + 1
                            self._update_summary_locked(
                                stage_groups,
                                scanned_valid_count,
                                total_bytes,
                                skipped_empty,
                                skipped_oversize,
                                failed_files,
                                failed_samples,
                            )
                        self._persist_snapshot(save_groups=True)
                        self._record_scan_history(
                            "STAGE_SNAPSHOT",
                            f"阶段快照落盘 ({idx}/{total_files} · {pct_now:.1f}%)，当前增量精确重复组 {len(stage_groups)} 组",
                        )
                        last_stage_snap_mono = time.monotonic()
                        last_state_flush_mono = last_stage_snap_mono
                        last_stage_snap_idx = idx
                    elif (
                        (idx % STATE_FLUSH_FILES == 0 and (now_mono - last_state_flush_mono) >= 3.0)
                        or (now_mono - last_state_flush_mono) >= STATE_FLUSH_INTERVAL_SEC
                    ):
                        self._persist_snapshot(save_groups=False)
                        last_state_flush_mono = time.monotonic()

                    if idx % 25 == 0:
                        time.sleep(0.001)

                restored_map.clear()
                if (chunk_start // CHUNK_STEP) % 4 == 0:
                    gc.collect()

            _flush_sqlite_pending()
            del txt_files, cached_stat_map
            gc.collect()

            if self._stop_requested:
                _finalize_interruption(self._stop_reason or "用户或系统请求停止扫描")
                return

            # 进入单次全局倒排与模糊包含聚类（仅在全部文件指纹就绪后执行 1 次！）
            with self._lock:
                self._scan_state["progress_pct"] = 96.0 if total_files > 0 else 100.0
                self._scan_state["last_phase"] = "全局倒排索引与高相似/包含聚类"
                self._scan_state["phase"] = (
                    f"指纹就绪（共 {len(by_exact_hash):,} 个唯一文本桶），正在执行全局相似与新旧版包含聚类…"
                )
            self._persist_snapshot(save_groups=False)

            groups, skipped_short = self._cluster_from_hash_buckets(
                by_exact_hash=by_exact_hash,
                skipped_empty=skipped_empty,
                containment_threshold=containment_threshold,
                similarity_threshold=similarity_threshold,
                min_effective_chars=min_effective_chars,
                enable_t2s=enable_t2s,
            )

            by_exact_hash.clear()
            dup_exact_hashes.clear()
            gc.collect()

            if self._stop_requested:
                with self._lock:
                    self._groups = groups
                _finalize_interruption(self._stop_reason or "全局聚类阶段收到停止请求")
                return

            elapsed = self._current_elapsed(t0_mono)
            elapsed_disp = format_duration_sec(elapsed)
            now_iso = datetime.now().isoformat(timespec="seconds")
            extra_notes: List[str] = []
            if resume and resumed_cached > 0:
                extra_notes.append(f"断点复用 {resumed_cached:,} 个，新扫 {newly_hashed:,} 个")
            if skipped_oversize:
                extra_notes.append(f"跳过超大文件 {skipped_oversize} 个")
            if failed_files:
                extra_notes.append(f"跳过异常文件 {failed_files} 个")
            note_suffix = f"（{'，'.join(extra_notes)}）" if extra_notes else ""

            with self._lock:
                self._is_flushing_final = True
                self._active_mono_start = None
                self._groups = groups
                self._groups_loaded = True
                self._last_groups_access_mono = time.monotonic()
                self._update_summary_locked(
                    groups,
                    scanned_valid_count,
                    total_bytes,
                    skipped_short,
                    skipped_oversize,
                    failed_files,
                    failed_samples,
                )
                self._scan_state.update(
                    {
                        "state": "completed",
                        "state_label": "已完成",
                        "can_resume": False,
                        "is_partial": False,
                        "snapshot_seq": int(self._scan_state.get("snapshot_seq") or 0) + 1,
                        "progress_pct": 100.0,
                        "last_phase": "扫描完成",
                        "phase": f"扫描完成，共发现 {len(groups):,} 组重复小说，总耗时 {elapsed_disp}{note_suffix}",
                        "processed": total_files,
                        "total": total_files,
                        "resumed_cached_files": resumed_cached,
                        "newly_hashed_files": newly_hashed,
                        "finished_at": time.time(),
                        "finished_at_iso": now_iso,
                        "interrupted_at": None,
                        "interrupt_reason": None,
                        "elapsed_sec": elapsed,
                        "elapsed_display": elapsed_disp,
                        "error": None,
                    }
                )
            try:
                self._persist_snapshot(save_groups=True)
                self._record_scan_history(
                    "SCAN_COMPLETED",
                    f"扫描完成，有效文件 {scanned_valid_count} 个（复用 {resumed_cached} / 新算 {newly_hashed}），发现 {len(groups)} 组重复",
                )
            finally:
                with self._lock:
                    self._is_flushing_final = False
            self.fp_store.checkpoint_wal()
            release_idle_memory()
        except Exception as exc:
            traceback.print_exc()
            err_summary = f"{type(exc).__name__}: {exc}"
            _finalize_interruption(
                reason=f"扫描过程中发生未预期异常 ({err_summary})",
                err_detail=err_summary,
                event_code="SCAN_ERROR_INTERRUPTED",
            )

    def _cluster_from_hash_buckets(
        self,
        by_exact_hash: Dict[str, List[SlimEntry]],
        skipped_empty: int,
        containment_threshold: float,
        similarity_threshold: float,
        min_effective_chars: int,
        enable_t2s: bool = True,
    ) -> Tuple[List[DuplicateGroup], int]:
        """
        面向 10 万+ 文件的单次高速全局聚类：
        1. 每个唯一 exact_hash 选出 1 个最佳代表参与跨版本模糊/包含召回；
        2. 稀疏倒排抽样 ((ch & 0x7) == 0) + 常量高频停用块封顶 (MAX_INVERTED_POSTING_LEN = 48)，彻底消灭平方级热点膨胀；
        3. 连通分量内执行基准保留项星型直接覆盖校验，防止 A-C-B 残缺传递误判；
        4. 仅对最终进入重复组的文件从 SQLite 批量读取编码与首尾摘要。
        """
        skipped_short = skipped_empty
        reps: List[SlimEntry] = []

        for h in sorted(by_exact_hash.keys()):
            bucket = by_exact_hash[h]
            rep = self.pick_best_keeper(bucket)
            # 确保代表持有该桶唯一的切块数组
            if not rep.chunk_hashes and bucket[0].chunk_hashes:
                rep.chunk_hashes, bucket[0].chunk_hashes = (
                    bucket[0].chunk_hashes,
                    EMPTY_UINT64_ARRAY,
                )
            if rep.pure_chars >= min_effective_chars:
                reps.append(rep)
            else:
                skipped_short += 1

        num_reps = len(reps)
        inverted: Dict[int, List[int]] = defaultdict(list)
        title_buckets: Dict[str, List[int]] = defaultdict(list)

        # 大规模自适应稀疏索引掩码：书库超 2 万唯一代表时采用 1/8 稀疏键入倒排，兼顾召回率与极低内存
        idx_mask = 0x7 if num_reps > 20000 else 0x3

        for idx, rep in enumerate(reps):
            if len(rep.core_title) >= 2:
                tb = title_buckets[rep.core_title]
                if len(tb) <= 32:
                    tb.append(idx)

            ch_arr = rep.chunk_hashes
            if len(ch_arr) < 48 or rep.hash_mask >= idx_mask:
                for ch in ch_arr:
                    lst = inverted[ch]
                    if len(lst) <= MAX_INVERTED_POSTING_LEN:
                        lst.append(idx)
            else:
                for ch in ch_arr:
                    if (ch & idx_mask) == 0:
                        lst = inverted[ch]
                        if len(lst) <= MAX_INVERTED_POSTING_LEN:
                            lst.append(idx)
            if idx % 5000 == 4999:
                time.sleep(0.001)

        pair_hits: Dict[Tuple[int, int], int] = defaultdict(int)
        for posting in inverted.values():
            plen = len(posting)
            if plen < 2 or plen > MAX_INVERTED_POSTING_LEN:
                continue
            for i_pos in range(plen):
                u = posting[i_pos]
                for j_pos in range(i_pos + 1, plen):
                    v = posting[j_pos]
                    key = (u, v) if u < v else (v, u)
                    pair_hits[key] += 1
        del inverted

        candidate_pairs: Set[Tuple[int, int]] = set()
        for (u, v), hits in pair_hits.items():
            min_chunks = min(len(reps[u].chunk_hashes), len(reps[v].chunk_hashes))
            max_mask = reps[u].hash_mask | reps[v].hash_mask
            req_hits = 1 if (min_chunks < 24 or max_mask >= idx_mask) else 2
            if hits >= req_hits:
                candidate_pairs.add((u, v))
        del pair_hits

        for bucket_indices in title_buckets.values():
            if 2 <= len(bucket_indices) <= 30:
                for i_pos in range(len(bucket_indices)):
                    u = bucket_indices[i_pos]
                    for j_pos in range(i_pos + 1, len(bucket_indices)):
                        v = bucket_indices[j_pos]
                        candidate_pairs.add((u, v) if u < v else (v, u))
        del title_buckets

        @functools.lru_cache(maxsize=6)
        def cached_pure_text(rel: str) -> str:
            return self._load_pure_text_on_demand(rel, enable_t2s=enable_t2s)

        adj: Dict[int, Set[int]] = defaultdict(set)
        pair_scores: Dict[Tuple[int, int], Tuple[float, float]] = {}

        def get_pair_score(u: int, v: int) -> Tuple[float, float]:
            key = (u, v) if u < v else (v, u)
            if key not in pair_scores:
                pair_scores[key] = self._compare_pair(
                    reps[u], reps[v], cached_pure_text, containment_threshold
                )
            return pair_scores[key]

        for pair_idx, (u, v) in enumerate(candidate_pairs, start=1):
            if self._stop_requested:
                break
            sim, contain = get_pair_score(u, v)
            shorter_chars = min(reps[u].pure_chars, reps[v].pure_chars)
            if self._is_duplicate_pair(
                shorter_chars, sim, contain, containment_threshold, similarity_threshold
            ):
                adj[u].add(v)
                adj[v].add(u)
            if pair_idx % 400 == 0:
                time.sleep(0.001)
        del candidate_pairs

        visited_reps: Set[int] = set()
        verified_rep_clusters: List[List[int]] = []

        for start_idx in range(num_reps):
            if start_idx in visited_reps:
                continue
            if start_idx not in adj:
                visited_reps.add(start_idx)
                verified_rep_clusters.append([start_idx])
                continue

            comp: List[int] = []
            queue = [start_idx]
            visited_reps.add(start_idx)
            while queue:
                curr = queue.pop()
                comp.append(curr)
                for nxt in adj[curr]:
                    if nxt not in visited_reps:
                        visited_reps.add(nxt)
                        queue.append(nxt)

            remaining = comp[:]
            while remaining:
                if len(remaining) == 1:
                    verified_rep_clusters.append(remaining)
                    break
                best_rep_entry = self.pick_best_keeper([reps[i] for i in remaining])
                keeper_idx = next(
                    i for i in remaining if reps[i].rel_path == best_rep_entry.rel_path
                )
                covered = [keeper_idx]
                uncovered: List[int] = []
                for other_idx in remaining:
                    if other_idx == keeper_idx:
                        continue
                    sim, contain = get_pair_score(keeper_idx, other_idx)
                    shorter_chars = min(
                        reps[keeper_idx].pure_chars, reps[other_idx].pure_chars
                    )
                    if self._is_duplicate_pair(
                        shorter_chars,
                        sim,
                        contain,
                        containment_threshold,
                        similarity_threshold,
                    ):
                        covered.append(other_idx)
                    else:
                        uncovered.append(other_idx)
                verified_rep_clusters.append(covered)
                remaining = uncovered

        used_hashes: Set[str] = set()
        raw_file_clusters: List[List[SlimEntry]] = []

        for rep_cluster in verified_rep_clusters:
            files_in_cluster: List[SlimEntry] = []
            for r_idx in rep_cluster:
                h = reps[r_idx].exact_hash
                used_hashes.add(h)
                files_in_cluster.extend(by_exact_hash[h])
            if len(files_in_cluster) >= 2:
                raw_file_clusters.append(files_in_cluster)

        for h, bucket in by_exact_hash.items():
            if h not in used_hashes and len(bucket) >= 2:
                raw_file_clusters.append(list(bucket))

        # 仅对命中重复组的文件，一次性从 SQLite 批量加载编码与首尾摘要预览
        dup_rel_paths = [e.rel_path for cluster in raw_file_clusters for e in cluster]
        display_meta = self.fp_store.fetch_display_meta(dup_rel_paths)
        del dup_rel_paths

        built_groups: List[DuplicateGroup] = []
        for files_cluster in raw_file_clusters:
            group = self._build_group_view(
                group_id=0,
                files_cluster=files_cluster,
                display_meta=display_meta,
                get_pure_text_fn=cached_pure_text,
                containment_threshold=containment_threshold,
            )
            built_groups.append(group)

        # 初始基准排序：完全重复组优先 -> 可释放空间降序 -> 最大有效字数降序 -> 基准路径字典序（全序无抖动）
        built_groups.sort(
            key=lambda g: (
                0 if g.group_type == "exact" else 1,
                -g.removable_bytes,
                -g.max_effective_chars,
                g.keep_rel_path,
            )
        )
        for idx, grp in enumerate(built_groups, start=1):
            grp.group_id = idx

        cached_pure_text.cache_clear()
        pair_scores.clear()
        return built_groups, skipped_short

    def _build_group_view(
        self,
        group_id: int,
        files_cluster: List[SlimEntry],
        display_meta: Dict[str, Tuple[str, bool, str, str]],
        get_pure_text_fn: Any,
        containment_threshold: float,
    ) -> DuplicateGroup:
        keeper = self.pick_best_keeper(files_cluster)
        unique_hashes = {e.exact_hash for e in files_cluster}
        is_all_same_hash = len(unique_hashes) == 1

        others = [e for e in files_cluster if e.rel_path != keeper.rel_path]
        others.sort(key=lambda e: (-e.effective_chars, e.rel_path))
        ordered = [keeper] + others

        file_views: List[GroupFileView] = []
        removable_bytes = 0
        max_sim = 0.0
        all_non_keep_fully_covered = True

        # 建立 exact_hash -> 持有切块数组的代表映射（供组内不同版本同哈希副本计算相对推荐项的相似度）
        rep_by_hash: Dict[str, SlimEntry] = {}
        for e in files_cluster:
            if e.exact_hash not in rep_by_hash or e.chunk_hashes:
                rep_by_hash[e.exact_hash] = e
        keeper_rep = rep_by_hash.get(keeper.exact_hash, keeper)

        for entry in ordered:
            is_keep = entry.rel_path == keeper.rel_path
            mtime_str = _safe_format_mtime(entry.mtime)
            char_diff = entry.effective_chars - keeper.effective_chars
            fname = entry.rel_path.rsplit("/", 1)[-1]
            enc, has_err, head_prev, tail_prev = display_meta.get(
                entry.rel_path,
                (
                    "UTF-8" if (entry.flags & FLAG_IS_UTF8) else "GB18030",
                    bool(entry.flags & FLAG_HAS_DECODE_ERR),
                    "",
                    "",
                ),
            )

            if is_keep:
                rel_type = "keep"
                rel_label = "推荐保留（最完整基准）"
                sim, contain = 1.0, 1.0
            elif entry.exact_hash == keeper.exact_hash:
                rel_type = "exact"
                rel_label = "100% 正文完全一致"
                sim, contain = 1.0, 1.0
                removable_bytes += entry.size_bytes
                max_sim = max(max_sim, 1.0)
            else:
                entry_rep = rep_by_hash.get(entry.exact_hash, entry)
                sim, contain = self._compare_pair(
                    entry_rep, keeper_rep, get_pure_text_fn, containment_threshold
                )
                removable_bytes += entry.size_bytes
                max_sim = max(max_sim, sim, contain)
                # 当非保留项字数不大于推荐项且包含度达到 100.0% (>= 0.9995) 时，其有效正文已被推荐保留项 100% 无损覆盖
                is_full_contain = (
                    entry.effective_chars <= keeper.effective_chars
                    and contain >= 0.9995
                )
                if not is_full_contain:
                    all_non_keep_fully_covered = False

                if is_full_contain:
                    rel_type = "contained"
                    diff_note = (
                        f"（旧版/子集，少 {abs(char_diff):,} 字）"
                        if char_diff < 0
                        else "（标点差异，正文 100% 一致）"
                    )
                    rel_label = f"100% 完全包含于推荐项{diff_note}"
                elif entry.effective_chars < keeper.effective_chars and contain >= containment_threshold:
                    rel_type = "contained"
                    rel_label = f"旧版/子集 · {contain * 100:.1f}% 包含于推荐项（少 {abs(char_diff):,} 字）"
                else:
                    rel_type = "similar"
                    diff_tag = (
                        f"少 {abs(char_diff):,} 字"
                        if char_diff < 0
                        else ("字数相同" if char_diff == 0 else f"多 {char_diff:,} 字")
                    )
                    rel_label = f"高相似 {sim * 100:.1f}% · 包含度 {contain * 100:.1f}%（{diff_tag}）"

            file_views.append(
                GroupFileView(
                    rel_path=entry.rel_path,
                    filename=fname,
                    size_bytes=entry.size_bytes,
                    mtime_str=mtime_str,
                    encoding=enc,
                    has_decode_error=has_err,
                    effective_chars=entry.effective_chars,
                    exact_hash_short=entry.exact_hash[:12],
                    is_recommended_keep=is_keep,
                    relation_type=rel_type,
                    relation_label=rel_label,
                    similarity=round(sim, 4),
                    containment=round(contain, 4),
                    char_diff=char_diff,
                    head_preview=head_prev,
                    tail_preview=tail_prev,
                )
            )

        # 100% 正文一致组 与 组内所有重复项均 100% 包含于推荐保留项的无损子集组，统一归入“完全重复组”
        is_exact_group = is_all_same_hash or all_non_keep_fully_covered
        group_type = "exact" if is_exact_group else "similar"
        if is_all_same_hash:
            group_type_label = "完全重复组"
        elif is_exact_group:
            group_type_label = "完全重复组（100%包含）"
        else:
            group_type_label = "高相似/包含组"

        # 组内非保留项按相似度/包含度降序 -> 有效字数降序 -> 体积降序 -> 相对路径升序做确定性排序
        if len(file_views) > 2:
            keeper_view = file_views[0]
            dup_views = file_views[1:]
            dup_views.sort(
                key=lambda fv: (
                    -round(max(fv.similarity, fv.containment), 4),
                    -fv.effective_chars,
                    -fv.size_bytes,
                    fv.rel_path,
                )
            )
            file_views = [keeper_view] + dup_views

        return DuplicateGroup(
            group_id=group_id,
            group_type=group_type,
            group_type_label=group_type_label,
            keep_rel_path=keeper.rel_path,
            max_effective_chars=max(e.effective_chars for e in files_cluster),
            removable_count=len(files_cluster) - 1,
            removable_bytes=removable_bytes,
            max_similarity=round(max_sim, 4),
            files=file_views,
        )

    # ---------- 状态查询与双文件深度对比 ----------

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            st = dict(self._scan_state)
            st["version"] = APP_VERSION
            if self._is_flushing_final:
                st["state"] = "running"
                st["state_label"] = "正在写入结果快照"
            if st["state"] == "running" and self._active_mono_start is not None:
                elapsed = self._current_elapsed(self._active_mono_start)
                st["elapsed_sec"] = elapsed
                st["elapsed_display"] = format_duration_sec(elapsed)
            else:
                st["elapsed_display"] = format_duration_sec(float(st.get("elapsed_sec") or 0.0))
            return st

    def get_cleanup_status(self) -> Dict[str, Any]:
        with self._lock:
            cst = dict(self._cleanup_state)
            if cst["state"] == "running" and self._cleanup_mono_start is not None:
                elapsed = round(time.monotonic() - self._cleanup_mono_start, 2)
                cst["elapsed_sec"] = elapsed
                cst["elapsed_display"] = format_duration_sec(elapsed)
            else:
                cst["elapsed_display"] = format_duration_sec(float(cst.get("elapsed_sec") or 0.0))
            return cst

    @staticmethod
    def sort_duplicate_groups(
        groups: Iterable[DuplicateGroup],
        sort_by: str = "default",
        order: str = "desc",
    ) -> List[DuplicateGroup]:
        """
        对重复组列表执行确定性排序（全序无抖动）：

        支持的 sort_by 参数：
        - "default" (默认，向后兼容): 完全重复组优先 -> 可释放空间 -> 最大有效字数
        - "similarity": 按组最高相似度/包含度 (max_similarity) 排序（默认 desc 高相似度在前）
        - "bytes" / "removable_bytes": 按可释放空间字节数排序
        - "chars" / "max_effective_chars": 按组内最大有效字数排序
        - "count" / "file_count": 按组内文件数量排序

        支持的 order 参数：
        - "desc" (默认): 主排序指标从高到低
        - "asc": 主排序指标从低到高

        同分确定性 Tie-Breaker 规则（主排序指标相同时固定按以下优先级打破平局，确保跨进程/跨平台零顺序抖动）：
        1. 组类型优先级：完全重复组 ("exact") 优先于 高相似/包含组 ("similar")；
        2. 可释放空间更大者优先 (-removable_bytes)；
        3. 小说最大有效字数更多者优先 (-max_effective_chars)；
        4. 组内重复文件数更多者优先 (-len(files))；
        5. 推荐保留基准文件的相对路径字典序升序 (keep_rel_path，全局唯一)。
        """
        norm_sort = (sort_by or "default").strip().lower()
        norm_order = (order or "desc").strip().lower()

        valid_sorts = {
            "default",
            "similarity",
            "bytes",
            "removable_bytes",
            "chars",
            "max_effective_chars",
            "count",
            "file_count",
        }
        if norm_sort not in valid_sorts:
            raise ValueError(
                f"不支持的 sort_by 参数 '{sort_by}'，可选值: default, similarity, bytes, chars, count"
            )
        if norm_order not in ("desc", "asc"):
            raise ValueError(f"不支持的 order 参数 '{order}'，可选值: desc, asc")

        sign = -1 if norm_order == "desc" else 1

        def _tie_tail(g: DuplicateGroup) -> Tuple[int, int, int, int, str]:
            return (
                0 if g.group_type == "exact" else 1,
                -g.removable_bytes,
                -g.max_effective_chars,
                -len(g.files),
                g.keep_rel_path,
            )

        if norm_sort == "default":
            def _key(g: DuplicateGroup) -> Tuple[Any, ...]:
                exact_rank = 1 if g.group_type == "exact" else 0
                return (
                    sign * exact_rank,
                    sign * g.removable_bytes,
                    sign * g.max_effective_chars,
                    g.keep_rel_path,
                )
        elif norm_sort == "similarity":
            def _key(g: DuplicateGroup) -> Tuple[Any, ...]:
                return (sign * round(g.max_similarity, 6),) + _tie_tail(g)
        elif norm_sort in ("bytes", "removable_bytes"):
            def _key(g: DuplicateGroup) -> Tuple[Any, ...]:
                return (sign * g.removable_bytes, -round(g.max_similarity, 6)) + _tie_tail(g)
        elif norm_sort in ("chars", "max_effective_chars"):
            def _key(g: DuplicateGroup) -> Tuple[Any, ...]:
                return (sign * g.max_effective_chars, -round(g.max_similarity, 6)) + _tie_tail(g)
        else:  # count / file_count
            def _key(g: DuplicateGroup) -> Tuple[Any, ...]:
                return (sign * len(g.files), -round(g.max_similarity, 6)) + _tie_tail(g)

        return sorted(groups, key=_key)

    def get_results(
        self,
        sort_by: str = "default",
        order: str = "desc",
        group_type: str = "all",
        min_similarity: Optional[float] = None,
        query: str = "",
    ) -> Dict[str, Any]:
        """
        查询当前重复组结果（支持候选集过滤后再按相似度等维度确定性排序）：
        - 未传任何新参数时保持原有默认顺序与返回结构 {"status": ..., "groups": [...]} 100% 向后兼容；
        - 若内存缓存曾因长时间空闲被自动卸载，首次调用时自动从持久化快照透明加载。
        """
        norm_type = (group_type or "all").strip().lower()
        if norm_type not in ("all", "exact", "similar"):
            raise ValueError(f"不支持的 group_type 参数 '{group_type}'，可选值: all, exact, similar")

        min_sim_val: Optional[float] = None
        if min_similarity is not None:
            min_sim_val = float(min_similarity)
            if min_sim_val < 0.0 or min_sim_val > 1.0:
                raise ValueError("min_similarity 必须在 0.0 到 1.0 之间")

        kw = (query or "").strip().lower()

        self._ensure_groups_loaded()
        with self._lock:
            self._last_groups_access_mono = time.monotonic()
            candidates: List[DuplicateGroup] = self._groups
            use_t2s_kw = _parse_bool_flag(
                self._scan_state["params"].get("enable_t2s"), self.default_enable_t2s
            )
            kw_cmp = normalize_trad_to_simp(kw) if (kw and use_t2s_kw) else kw

            # 先做轻量候选集过滤，再对命中集执行排序键评估
            if norm_type != "all" or min_sim_val is not None or kw_cmp:
                filtered: List[DuplicateGroup] = []
                for g in candidates:
                    if norm_type != "all" and g.group_type != norm_type:
                        continue
                    if min_sim_val is not None and g.max_similarity < min_sim_val:
                        continue
                    if kw_cmp:
                        if use_t2s_kw:
                            matched = any(
                                kw_cmp in normalize_trad_to_simp(f.filename).lower()
                                or kw_cmp in normalize_trad_to_simp(f.rel_path).lower()
                                or kw_cmp in normalize_trad_to_simp(f.head_preview).lower()
                                or kw_cmp in normalize_trad_to_simp(f.tail_preview).lower()
                                for f in g.files
                            )
                        else:
                            matched = any(
                                kw_cmp in f.filename.lower()
                                or kw_cmp in f.rel_path.lower()
                                or kw_cmp in f.head_preview.lower()
                                or kw_cmp in f.tail_preview.lower()
                                for f in g.files
                            )
                        if not matched:
                            continue
                    filtered.append(g)
                candidates = filtered

            # 未传自定义排序且为默认降序时直接复用已排好的基准列表，省去重复排序开销
            if (sort_by or "default").strip().lower() == "default" and (order or "desc").strip().lower() == "desc":
                ordered_groups = candidates
            else:
                ordered_groups = self.sort_duplicate_groups(
                    candidates, sort_by=sort_by, order=order
                )

            return {
                "status": self.get_status(),
                "groups": [g.to_dict() for g in ordered_groups],
            }

    def get_file_comparison(self, left_rel: str, right_rel: str) -> Dict[str, Any]:
        def read_sections(rel: str) -> Dict[str, Any]:
            full = self.resolve_scan_rel_path(rel)
            if not full.exists():
                raise FileNotFoundError(f"文件不存在或已移入隔离区: {rel}")
            st = full.lstat()
            if st.st_size > self.max_file_bytes:
                raise ValueError(
                    f"文件体积超过上限 ({self.max_file_bytes // (1024 * 1024)}MB)，不支持在线全文对比"
                )
            raw = full.read_bytes()
            file_size = len(raw)
            decoded, enc, _ = decode_txt_bytes(raw)
            del raw
            cleaned = strip_discuz_and_noise(decoded)
            del decoded
            eff_chars = len(ALL_WHITESPACE_RE.sub("", cleaned))

            seg_len = 900
            win = 3200
            n = len(cleaned)
            if n <= win:
                body = _collapse_excerpt_slice(cleaned)
                if len(body) <= seg_len:
                    head = middle = tail = body
                else:
                    head = body[:seg_len] + "\n…"
                    mid_s = max(0, (len(body) // 2) - (seg_len // 2))
                    middle = "…\n" + body[mid_s : mid_s + seg_len] + "\n…"
                    tail = "…\n" + body[-seg_len:]
            else:
                head_s = _collapse_excerpt_slice(cleaned[:win])
                mid_pos = max(0, (n // 2) - (win // 2))
                mid_s = _collapse_excerpt_slice(cleaned[mid_pos : mid_pos + win])
                tail_s = _collapse_excerpt_slice(cleaned[-win:])
                head = (head_s[:seg_len] + "\n…") if len(head_s) > seg_len else head_s
                middle = "…\n" + mid_s[:seg_len] + "\n…"
                tail = ("…\n" + tail_s[-seg_len:]) if len(tail_s) > seg_len else tail_s
            del cleaned

            return {
                "rel_path": rel,
                "filename": full.name,
                "size_bytes": file_size,
                "encoding": enc,
                "effective_chars": eff_chars,
                "head": head,
                "middle": middle,
                "tail": tail,
            }

        return {
            "left": read_sections(left_rel),
            "right": read_sections(right_rel),
        }

    def open_txt_file(
        self, rel_path: str, raw_bytes: bool = False
    ) -> Tuple[Path, str, Optional[bytes]]:
        """
        直接打开原 .txt 小说文件（只读，绝不修改磁盘文件）：
        - raw_bytes=True：用于原始文件下载，返回磁盘路径供 HTTP 流式分块输出；
        - raw_bytes=False（默认）：自动识别 GB18030/GBK/UTF-16/UTF-8 并统一转为 UTF-8 纯文本，确保浏览器新标签页直开绝不乱码。
        """
        full = self.resolve_scan_rel_path(rel_path)
        if not full.exists() or not full.is_file():
            raise FileNotFoundError(f"文件不存在或已移入隔离区: {rel_path}")
        st = full.lstat()
        if raw_bytes:
            return full, "ORIGINAL", None
        if st.st_size > self.max_file_bytes:
            raise ValueError(
                f"文件体积超过在线直开上限 ({self.max_file_bytes // (1024 * 1024)}MB)，请使用下载原文件查看"
            )
        raw = full.read_bytes()
        decoded, enc, _ = decode_txt_bytes(raw)
        del raw
        utf8_payload = decoded.encode("utf-8")
        del decoded
        return full, enc, utf8_payload

    @staticmethod
    def _iter_substantive_lines(
        text: str, use_t2s: bool
    ) -> Iterator[Tuple[int, int, str]]:
        """
        O(1) 额外内存流式生成非空白、非 Discuz! 版务干扰行的 (行起始字符偏移, 1-based行号, 归一化行文本)，
        用于在百万字长篇小说间毫秒级精确定位首处实质正文差异行或短版截断处。
        """
        pos = 0
        line_no = 1
        n = len(text)
        while pos < n:
            nl = text.find("\n", pos)
            if nl == -1:
                raw_line = text[pos:]
                next_pos = n
            else:
                raw_line = text[pos:nl]
                next_pos = nl + 1

            stripped = raw_line.strip()
            if stripped:
                cleaned_ln = ZERO_WIDTH_RE.sub("", stripped)
                skip = False
                if len(cleaned_ln) <= 220:
                    if ("附件" in cleaned_ln and DISCUZ_ATTACH_LINE_RE.match(cleaned_ln)) or (
                        ("本帖" in cleaned_ln or "本主" in cleaned_ln)
                        and (
                            DISCUZ_PSTATUS_LINE_RE.match(cleaned_ln)
                            or DISCUZ_THREADMOD_LINE_RE.match(cleaned_ln)
                        )
                    ):
                        skip = True
                    elif "本帖" in cleaned_ln or "本主" in cleaned_ln:
                        cleaned_ln = DISCUZ_PSTATUS_INLINE_RE.sub("", cleaned_ln)
                        cleaned_ln = DISCUZ_THREADMOD_INLINE_RE.sub("", cleaned_ln)
                if not skip:
                    compact_ln = ALL_WHITESPACE_RE.sub("", cleaned_ln)
                    if compact_ln:
                        if use_t2s:
                            compact_ln = normalize_trad_to_simp(compact_ln)
                        yield (pos, line_no, compact_ln)

            pos = next_pos
            line_no += 1

    @staticmethod
    def _snap_context_offset(text: str, target_offset: int, lead_chars: int = 450) -> int:
        """将跳转目标字符偏移向前对齐到最近的换行符边界，保留适量上下文并保证行首完整。"""
        n = len(text)
        if n == 0 or target_offset <= 0:
            return 0
        clamped = min(n, max(0, target_offset))
        start_probe = max(0, clamped - max(0, lead_chars))
        if start_probe == 0:
            return 0
        nl = text.find("\n", start_probe)
        if nl != -1 and nl < clamped:
            return nl + 1
        prev_nl = text.rfind("\n", 0, clamped)
        return (prev_nl + 1) if prev_nl != -1 else 0

    @staticmethod
    def _slice_aligned_window(
        text: str,
        rel_path: str,
        filename: str,
        size_bytes: int,
        encoding: str,
        effective_chars: int,
        total_lines: int,
        offset: int,
        limit: int,
    ) -> Dict[str, Any]:
        n = len(text)
        start = min(n, max(0, offset))
        if start > 0 and start < n and text[start - 1] != "\n":
            prev_nl = text.rfind("\n", max(0, start - 600), start)
            if prev_nl != -1:
                start = prev_nl + 1

        end = min(n, start + limit)
        if end < n:
            tail_nl = text.rfind("\n", max(start + 1000, end - 2400), end)
            if tail_nl != -1 and tail_nl >= start:
                end = tail_nl + 1

        chunk = text[start:end]
        start_line = 1 + text.count("\n", 0, start)
        chunk_lines = chunk.count("\n") + (1 if (chunk and not chunk.endswith("\n")) else 0)
        end_line = start_line + max(0, chunk_lines - 1) if chunk else start_line

        return {
            "rel_path": rel_path,
            "filename": filename,
            "size_bytes": size_bytes,
            "encoding": encoding,
            "total_chars": n,
            "effective_chars": effective_chars,
            "total_lines": total_lines,
            "offset": start,
            "end_offset": end,
            "start_line": start_line,
            "end_line": end_line,
            "has_prev": start > 0,
            "has_more": end < n,
            "content": chunk,
        }

    def get_full_txt_comparison(
        self,
        left_rel: str,
        right_rel: str,
        left_offset: int = 0,
        right_offset: Optional[int] = None,
        limit: int = 120000,
        clean: bool = False,
        include_markers: bool = True,
        search_query: str = "",
        search_from: int = 0,
    ) -> Dict[str, Any]:
        """
        读取两个 .txt 小说完整文本用于双栏全文阅读与逐行对比（绝不修改原文件，请求结束立即释放全文内存）：
        - 默认展示原汁原味原始 TXT 全文（clean=False），可选开启 clean=True 剥离 Discuz! 版务提示；
        - 单次窗口默认加载 12 万字符（约 250 页图书，中短篇一次即加载 100% 全文；长篇支持无缝连续滚动加载或按章节/进度/差异点秒跳）；
        - 自动计算 O(N) 首处实质正文差异行 (first_diff)、短版截断末尾位置 (shorter_end)、双栏章节大纲对齐点 (chapters) 及跨简繁全文搜索定位。
        """
        win_limit = max(2000, min(400000, int(limit or 120000)))
        l_off = max(0, int(left_offset or 0))
        r_off = l_off if right_offset is None else max(0, int(right_offset))
        use_t2s = _parse_bool_flag(
            self._scan_state["params"].get("enable_t2s"), self.default_enable_t2s
        )

        def _load_txt(rel: str) -> Tuple[str, str, int, int, int, str]:
            full = self.resolve_scan_rel_path(rel)
            if not full.exists() or not full.is_file():
                raise FileNotFoundError(f"文件不存在或已移入隔离区: {rel}")
            st = full.lstat()
            if st.st_size > self.max_file_bytes:
                raise ValueError(
                    f"文件体积超过上限 ({self.max_file_bytes // (1024 * 1024)}MB)，请点击“直接打开TXT”或下载查看"
                )
            raw = full.read_bytes()
            fsize = len(raw)
            decoded, enc, _ = decode_txt_bytes(raw)
            del raw
            norm_nl = decoded.replace("\r\n", "\n").replace("\r", "\n")
            del decoded
            cleaned_for_cnt = strip_discuz_and_noise(norm_nl)
            eff_chars = len(ALL_WHITESPACE_RE.sub("", cleaned_for_cnt))
            body = cleaned_for_cnt if clean else norm_nl
            del cleaned_for_cnt
            if not clean:
                del norm_nl
            tot_lines = (body.count("\n") + 1) if body else 0
            return full.name, enc, fsize, eff_chars, tot_lines, body

        l_name, l_enc, l_size, l_eff, l_lines, l_text = _load_txt(left_rel)
        r_name, r_enc, r_size, r_eff, r_lines, r_text = _load_txt(right_rel)

        try:
            search_hit: Optional[Dict[str, Any]] = None
            kw = (search_query or "").strip()
            if kw:
                kw_low = kw.lower()
                kw_norm = normalize_trad_to_simp(kw_low) if use_t2s else kw_low
                start_from = max(0, int(search_from or 0))

                def _find_kw(txt: str, from_idx: int) -> int:
                    hay = normalize_trad_to_simp(txt).lower() if use_t2s else txt.lower()
                    idx = hay.find(kw_norm, min(len(hay), from_idx))
                    if idx == -1 and from_idx > 0:
                        idx = hay.find(kw_norm, 0)
                    return idx

                l_hit = _find_kw(l_text, start_from)
                r_hit = _find_kw(r_text, start_from)
                if l_hit != -1 or r_hit != -1:
                    if l_hit != -1:
                        l_off = self._snap_context_offset(l_text, l_hit, lead_chars=300)
                    if r_hit != -1:
                        r_off = self._snap_context_offset(r_text, r_hit, lead_chars=300)
                    elif l_hit != -1 and len(l_text) > 0:
                        ratio = l_hit / max(1, len(l_text))
                        r_off = self._snap_context_offset(
                            r_text, int(ratio * len(r_text)), lead_chars=300
                        )
                    if l_hit == -1 and r_hit != -1 and len(r_text) > 0:
                        ratio = r_hit / max(1, len(r_text))
                        l_off = self._snap_context_offset(
                            l_text, int(ratio * len(l_text)), lead_chars=300
                        )
                    next_from = max(
                        (l_hit + len(kw)) if l_hit != -1 else 0,
                        (r_hit + len(kw)) if r_hit != -1 else 0,
                    )
                    search_hit = {
                        "found": True,
                        "query": kw,
                        "left_match_offset": l_hit,
                        "right_match_offset": r_hit,
                        "left_match_line": (1 + l_text.count("\n", 0, l_hit)) if l_hit != -1 else None,
                        "right_match_line": (1 + r_text.count("\n", 0, r_hit)) if r_hit != -1 else None,
                        "next_search_from": next_from,
                    }
                else:
                    search_hit = {"found": False, "query": kw, "next_search_from": 0}

            markers: Optional[Dict[str, Any]] = None
            if include_markers:
                identical_raw = (l_text == r_text)
                first_diff: Optional[Dict[str, Any]] = None

                if not identical_raw:
                    for l_item, r_item in zip_longest(
                        self._iter_substantive_lines(l_text, use_t2s),
                        self._iter_substantive_lines(r_text, use_t2s),
                    ):
                        if l_item is None and r_item is not None:
                            first_diff = {
                                "kind": "shorter_cutoff",
                                "label": f"左侧于末尾结束，右侧自第 {r_item[1]} 行起多出后续正文",
                                "left_offset": self._snap_context_offset(l_text, len(l_text), 500),
                                "right_offset": self._snap_context_offset(r_text, r_item[0], 500),
                                "left_line": max(1, l_lines),
                                "right_line": r_item[1],
                            }
                            break
                        if r_item is None and l_item is not None:
                            first_diff = {
                                "kind": "shorter_cutoff",
                                "label": f"右侧（短版）在此结束，左侧推荐项自第 {l_item[1]} 行起继续后续章节",
                                "left_offset": self._snap_context_offset(l_text, l_item[0], 500),
                                "right_offset": self._snap_context_offset(r_text, len(r_text), 500),
                                "left_line": l_item[1],
                                "right_line": max(1, r_lines),
                            }
                            break
                        if l_item is not None and r_item is not None and l_item[2] != r_item[2]:
                            first_diff = {
                                "kind": "content_diff",
                                "label": f"首处实质正文差异（左第 {l_item[1]} 行 vs 右第 {r_item[1]} 行）",
                                "left_offset": self._snap_context_offset(l_text, l_item[0], 350),
                                "right_offset": self._snap_context_offset(r_text, r_item[0], 350),
                                "left_line": l_item[1],
                                "right_line": r_item[1],
                            }
                            break

                    if first_diff is None:
                        # 实质正文（去空白/简繁归一化后）100%一致，仅存在排版换行/版务行或简繁字形差异
                        raw_diff_idx = 0
                        min_n = min(len(l_text), len(r_text))
                        while raw_diff_idx < min_n and l_text[raw_diff_idx] == r_text[raw_diff_idx]:
                            raw_diff_idx += 1
                        l_ln = 1 + l_text.count("\n", 0, raw_diff_idx)
                        r_ln = 1 + r_text.count("\n", 0, raw_diff_idx)
                        first_diff = {
                            "kind": "format_or_script_diff",
                            "label": f"正文内容一致，仅在排版空白/版务或简繁字形有差异（首处位于第 {l_ln} 行）",
                            "left_offset": self._snap_context_offset(l_text, raw_diff_idx, 300),
                            "right_offset": self._snap_context_offset(r_text, raw_diff_idx, 300),
                            "left_line": l_ln,
                            "right_line": r_ln,
                        }

                shorter_end: Optional[Dict[str, Any]] = None
                if abs(len(l_text) - len(r_text)) >= 30:
                    if len(r_text) < len(l_text):
                        anchor_l = (
                            first_diff["left_offset"]
                            if (first_diff and first_diff["kind"] == "shorter_cutoff")
                            else self._snap_context_offset(l_text, len(r_text), 600)
                        )
                        shorter_end = {
                            "shorter_side": "right",
                            "label": f"右侧短版末尾位置（右共 {len(r_text):,} 字符 / 左共 {len(l_text):,} 字符）",
                            "left_offset": anchor_l,
                            "right_offset": self._snap_context_offset(r_text, len(r_text), 600),
                        }
                    else:
                        anchor_r = (
                            first_diff["right_offset"]
                            if (first_diff and first_diff["kind"] == "shorter_cutoff")
                            else self._snap_context_offset(r_text, len(l_text), 600)
                        )
                        shorter_end = {
                            "shorter_side": "left",
                            "label": f"左侧短版末尾位置（左共 {len(l_text):,} 字符 / 右共 {len(r_text):,} 字符）",
                            "left_offset": self._snap_context_offset(l_text, len(l_text), 600),
                            "right_offset": anchor_r,
                        }

                # 提取章节目录大纲并自动对齐右侧同名章节偏移，方便点击任意章节双栏同步对齐对照
                right_chap_map: Dict[str, int] = {}
                for m in CHAPTER_HEADING_RE.finditer(r_text):
                    raw_t = m.group(0).strip()
                    key_t = ALL_WHITESPACE_RE.sub(
                        "", normalize_trad_to_simp(raw_t) if use_t2s else raw_t
                    ).lower()
                    if key_t and key_t not in right_chap_map:
                        right_chap_map[key_t] = m.start()
                        if len(right_chap_map) >= 1500:
                            break

                all_left_chaps: List[Tuple[str, int, int]] = []
                for m in CHAPTER_HEADING_RE.finditer(l_text):
                    raw_t = m.group(0).strip()
                    l_pos = m.start()
                    key_t = ALL_WHITESPACE_RE.sub(
                        "", normalize_trad_to_simp(raw_t) if use_t2s else raw_t
                    ).lower()
                    if key_t in right_chap_map:
                        r_pos = right_chap_map[key_t]
                    else:
                        r_pos = min(len(r_text), l_pos)
                    all_left_chaps.append((raw_t[:42], l_pos, r_pos))
                    if len(all_left_chaps) >= 1500:
                        break
                del right_chap_map

                if len(all_left_chaps) > 240:
                    step = len(all_left_chaps) / 240.0
                    sampled = [all_left_chaps[int(i * step)] for i in range(240)]
                else:
                    sampled = all_left_chaps

                markers = {
                    "identical_raw": identical_raw,
                    "first_diff": first_diff,
                    "shorter_end": shorter_end,
                    "chapters": [
                        {"title": t, "left_offset": lo, "right_offset": ro}
                        for (t, lo, ro) in sampled
                    ],
                }

            left_win = self._slice_aligned_window(
                l_text, left_rel, l_name, l_size, l_enc, l_eff, l_lines, l_off, win_limit
            )
            right_win = self._slice_aligned_window(
                r_text, right_rel, r_name, r_size, r_enc, r_eff, r_lines, r_off, win_limit
            )

            resp: Dict[str, Any] = {
                "clean": clean,
                "limit": win_limit,
                "left": left_win,
                "right": right_win,
            }
            if markers is not None:
                resp["markers"] = markers
            if search_hit is not None:
                resp["search_hit"] = search_hit
            return resp
        finally:
            del l_text, r_text

    # ---------- 安全隔离回收（支持后台异步实时进度条 + 同步调用兼容） ----------

    def start_cleanup_async(self, rel_paths: List[str]) -> Tuple[bool, str]:
        """异步启动批量安全移入隔离区任务，实时推送进度、百分比与六十进制真实计时。"""
        unique_rels = [str(p) for p in dict.fromkeys(rel_paths) if str(p).strip()]
        if not unique_rels:
            return False, "未选择需要移入隔离区的文件"

        with self._lock:
            if self._scan_state["state"] == "running":
                return False, "扫描正在进行中，请等待完成或先点击停止后再执行隔离移动"
            if self._cleanup_state["state"] == "running":
                return False, "已有安全隔离移动任务正在运行中，请稍候"

            batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")
            self._cleanup_mono_start = time.monotonic()
            self._cleanup_state = {
                "state": "running",
                "batch_id": batch_id,
                "phase": f"准备安全移动 {len(unique_rels):,} 个重复文件至隔离回收目录…",
                "processed": 0,
                "total": len(unique_rels),
                "moved_count": 0,
                "moved_bytes": 0,
                "error_count": 0,
                "progress_pct": 0.0,
                "current_file": "",
                "elapsed_sec": 0.0,
                "elapsed_display": "0s",
                "errors": [],
            }

        worker = threading.Thread(
            target=self._run_cleanup_blocking,
            args=(batch_id, unique_rels),
            daemon=True,
            name=f"novel-cleanup-{batch_id}",
        )
        worker.start()
        return True, "已启动安全隔离移动任务"

    def quarantine_files(self, rel_paths: List[str]) -> Dict[str, Any]:
        """同步执行安全隔离移动（供同步接口 /api/cleanup 及自动化测试直接调用）。"""
        if not rel_paths:
            return {"moved_count": 0, "moved_bytes": 0, "errors": [], "records": []}
        ok, msg = self.start_cleanup_async(rel_paths)
        if not ok:
            raise RuntimeError(msg)
        while True:
            cst = self.get_cleanup_status()
            if cst["state"] != "running":
                with self._lock:
                    return dict(self._last_cleanup_result)
            time.sleep(0.02)

    def _run_cleanup_blocking(self, batch_id: str, unique_rels: List[str]) -> None:
        t0_mono = self._cleanup_mono_start or time.monotonic()
        total = len(unique_rels)
        self._ensure_groups_loaded()

        file_context: Dict[str, Dict[str, Any]] = {}
        with self._lock:
            for grp in self._groups:
                for f in grp.files:
                    file_context[f.rel_path] = {
                        "group_id": grp.group_id,
                        "group_type": grp.group_type,
                        "keep_rel_path": grp.keep_rel_path,
                        "relation_label": f.relation_label,
                        "effective_chars": f.effective_chars,
                        "exact_hash_short": f.exact_hash_short,
                    }

        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        jsonl_log_path = self.quarantine_dir / "cleanup_operations.jsonl"
        text_log_path = self.quarantine_dir / "cleanup_operations.log"

        all_moved_records: List[Dict[str, Any]] = []
        pending_log_records: List[Dict[str, Any]] = []
        all_errors: List[Dict[str, str]] = []
        moved_set: Set[str] = set()
        moved_bytes = 0

        def _flush_audit_logs() -> None:
            if not pending_log_records:
                return
            with jsonl_log_path.open("a", encoding="utf-8") as jf:
                for rec in pending_log_records:
                    jf.write(json.dumps(rec, ensure_ascii=False) + "\n")
            with text_log_path.open("a", encoding="utf-8") as tf:
                for rec in pending_log_records:
                    tf.write(
                        f"[{rec['timestamp']}] MOVE '{rec['src_rel_path']}' -> "
                        f"quarantine/'{rec['quarantine_rel_path']}' "
                        f"({rec['size_bytes']} bytes, ref='{rec['kept_reference']}', {rec['relation']})\n"
                    )
            pending_log_records.clear()

        try:
            for idx, rel in enumerate(unique_rels, start=1):
                try:
                    src_path = self.resolve_scan_rel_path(rel)
                    if not src_path.exists() or not src_path.is_file():
                        all_errors.append({"rel_path": rel, "error": "源文件不存在或已被移动"})
                    else:
                        file_size = src_path.stat().st_size
                        rel_posix = src_path.relative_to(self.scan_dir).as_posix()
                        target_path = self.quarantine_dir / Path(rel_posix)
                        target_path.parent.mkdir(parents=True, exist_ok=True)

                        if target_path.exists():
                            stem = target_path.stem
                            suffix = target_path.suffix
                            counter = 1
                            while True:
                                candidate_name = f"{stem}__dup_{batch_id}_{counter}{suffix}"
                                candidate_target = target_path.with_name(candidate_name)
                                if not candidate_target.exists():
                                    target_path = candidate_target
                                    break
                                counter += 1

                        shutil.move(str(src_path), str(target_path))
                        quarantine_rel = target_path.relative_to(self.quarantine_dir).as_posix()

                        ctx = file_context.get(rel_posix, {})
                        now_iso = datetime.now().isoformat(timespec="seconds")
                        record = {
                            "record_id": f"{batch_id}_{len(all_moved_records) + 1}",
                            "timestamp": now_iso,
                            "action": "QUARANTINE_MOVE",
                            "src_rel_path": rel_posix,
                            "quarantine_rel_path": quarantine_rel,
                            "size_bytes": file_size,
                            "effective_chars": ctx.get("effective_chars"),
                            "hash_prefix": ctx.get("exact_hash_short"),
                            "group_type": ctx.get("group_type", "manual"),
                            "kept_reference": ctx.get("keep_rel_path", ""),
                            "relation": ctx.get("relation_label", ""),
                        }
                        all_moved_records.append(record)
                        pending_log_records.append(record)
                        moved_set.add(rel_posix)
                        moved_bytes += file_size
                except Exception as exc:
                    all_errors.append({"rel_path": rel, "error": str(exc)})

                if len(pending_log_records) >= 100:
                    _flush_audit_logs()

                elapsed_now = round(time.monotonic() - t0_mono, 2)
                pct_now = round((idx / total) * 100.0, 1) if total > 0 else 100.0
                if idx % 3 == 0 or idx == total:
                    with self._lock:
                        self._cleanup_state.update(
                            {
                                "processed": idx,
                                "moved_count": len(all_moved_records),
                                "moved_bytes": moved_bytes,
                                "error_count": len(all_errors),
                                "progress_pct": pct_now,
                                "current_file": rel,
                                "elapsed_sec": elapsed_now,
                                "elapsed_display": format_duration_sec(elapsed_now),
                                "phase": f"正在安全移入隔离回收区 ({idx:,}/{total:,})：{rel}",
                                "errors": all_errors[:50],
                            }
                        )
                if idx % 25 == 0:
                    time.sleep(0.001)

            _flush_audit_logs()
            if moved_set:
                self.fp_store.delete_paths(moved_set)
                self.fp_store.checkpoint_wal()
                self._prune_moved_from_groups(moved_set)
            release_idle_memory()

            elapsed_final = round(time.monotonic() - t0_mono, 2)
            err_tail = f"（另有 {len(all_errors)} 项跳过/失败）" if all_errors else ""
            with self._lock:
                self._cleanup_mono_start = None
                self._last_cleanup_result = {
                    "batch_id": batch_id,
                    "moved_count": len(all_moved_records),
                    "moved_bytes": moved_bytes,
                    "errors": all_errors,
                    "records": all_moved_records if len(all_moved_records) <= 2000 else all_moved_records[:2000],
                }
                self._cleanup_state.update(
                    {
                        "state": "completed",
                        "processed": total,
                        "moved_count": len(all_moved_records),
                        "moved_bytes": moved_bytes,
                        "error_count": len(all_errors),
                        "progress_pct": 100.0,
                        "elapsed_sec": elapsed_final,
                        "elapsed_display": format_duration_sec(elapsed_final),
                        "phase": (
                            f"安全隔离完成：已移入隔离回收目录 {len(all_moved_records):,} 个文件，"
                            f"总耗时 {format_duration_sec(elapsed_final)}{err_tail}"
                        ),
                        "errors": all_errors[:50],
                    }
                )
        except Exception as exc:
            traceback.print_exc()
            try:
                _flush_audit_logs()
                if moved_set:
                    self.fp_store.delete_paths(moved_set)
                    self._prune_moved_from_groups(moved_set)
            except Exception:
                pass
            elapsed_err = round(time.monotonic() - t0_mono, 2)
            with self._lock:
                self._cleanup_mono_start = None
                self._last_cleanup_result = {
                    "batch_id": batch_id,
                    "moved_count": len(all_moved_records),
                    "moved_bytes": moved_bytes,
                    "errors": all_errors + [{"rel_path": "", "error": str(exc)}],
                    "records": all_moved_records[:500],
                }
                self._cleanup_state.update(
                    {
                        "state": "error",
                        "elapsed_sec": elapsed_err,
                        "elapsed_display": format_duration_sec(elapsed_err),
                        "phase": f"隔离移动中途发生异常（已安全移动 {len(all_moved_records)} 项）: {exc}",
                        "errors": (all_errors + [{"rel_path": "", "error": str(exc)}])[:50],
                    }
                )

    def _prune_moved_from_groups(self, moved_rels: Set[str]) -> None:
        with self._lock:
            updated_groups: List[DuplicateGroup] = []
            for grp in self._groups:
                remaining_files = [f for f in grp.files if f.rel_path not in moved_rels]
                if len(remaining_files) < 2:
                    continue
                if not any(f.is_recommended_keep for f in remaining_files):
                    remaining_files[0].is_recommended_keep = True
                    remaining_files[0].relation_type = "keep"
                    remaining_files[0].relation_label = "推荐保留（剩余最完整项）"
                    grp.keep_rel_path = remaining_files[0].rel_path

                grp.files = remaining_files
                grp.max_effective_chars = max(f.effective_chars for f in remaining_files)
                grp.removable_count = sum(
                    1 for f in remaining_files if not f.is_recommended_keep
                )
                grp.removable_bytes = sum(
                    f.size_bytes for f in remaining_files if not f.is_recommended_keep
                )
                updated_groups.append(grp)

            self._groups = updated_groups
            summary = self._scan_state["summary"]
            summary["exact_groups"] = sum(
                1 for g in updated_groups if g.group_type == "exact"
            )
            summary["similar_groups"] = sum(
                1 for g in updated_groups if g.group_type == "similar"
            )
            summary["total_groups"] = len(updated_groups)
            summary["removable_files"] = sum(g.removable_count for g in updated_groups)
            summary["removable_bytes"] = sum(g.removable_bytes for g in updated_groups)
            self._scan_state["snapshot_seq"] = int(self._scan_state.get("snapshot_seq") or 0) + 1
        self._persist_snapshot(save_groups=True)

    def list_cleanup_logs(self, limit: int = 200) -> List[Dict[str, Any]]:
        jsonl_log_path = self.quarantine_dir / "cleanup_operations.jsonl"
        if not jsonl_log_path.exists():
            return []

        records: List[Dict[str, Any]] = []
        try:
            lines = jsonl_log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            for ln in reversed(lines):
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    item = json.loads(ln)
                except json.JSONDecodeError:
                    continue
                if item.get("action") == "QUARANTINE_MOVE":
                    q_rel = item.get("quarantine_rel_path", "")
                    try:
                        q_full = self.resolve_quarantine_rel_path(q_rel)
                        item["can_restore"] = q_full.exists() and q_full.is_file()
                    except ValueError:
                        item["can_restore"] = False
                else:
                    item["can_restore"] = False
                records.append(item)
                if len(records) >= limit:
                    break
        except OSError:
            return []
        return records

    def restore_quarantined_file(
        self, quarantine_rel_path: str, src_rel_path: str
    ) -> Dict[str, Any]:
        q_full = self.resolve_quarantine_rel_path(quarantine_rel_path)
        if not q_full.exists() or not q_full.is_file():
            raise FileNotFoundError(f"隔离区文件不存在或已被还原: {quarantine_rel_path}")

        dest_full = self.resolve_scan_rel_path(src_rel_path)
        if dest_full.exists():
            raise FileExistsError(
                f"原位置已存在同名文件，为防覆盖已中止还原: {src_rel_path}"
            )

        dest_full.parent.mkdir(parents=True, exist_ok=True)
        file_size = q_full.stat().st_size
        shutil.move(str(q_full), str(dest_full))

        now_iso = datetime.now().isoformat(timespec="seconds")
        record = {
            "record_id": f"restore_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            "timestamp": now_iso,
            "action": "RESTORE_FROM_QUARANTINE",
            "src_rel_path": src_rel_path,
            "quarantine_rel_path": quarantine_rel_path,
            "size_bytes": file_size,
        }
        jsonl_log_path = self.quarantine_dir / "cleanup_operations.jsonl"
        text_log_path = self.quarantine_dir / "cleanup_operations.log"
        with jsonl_log_path.open("a", encoding="utf-8") as jf:
            jf.write(json.dumps(record, ensure_ascii=False) + "\n")
        with text_log_path.open("a", encoding="utf-8") as tf:
            tf.write(
                f"[{now_iso}] RESTORE quarantine/'{quarantine_rel_path}' -> '{src_rel_path}' ({file_size} bytes)\n"
            )

        return record


# ==================== 5. 单页可视化 Web UI (v1.3.0 离线自包含) ====================

INDEX_HTML = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NAS 小说查重与安全清理 · Novel Duplicate Finder</title>
  <style>
    :root {
      --bg: #0f172a;
      --panel: #1e293b;
      --panel-alt: #243247;
      --border: #334155;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --primary: #3b82f6;
      --primary-hover: #2563eb;
      --keep: #10b981;
      --keep-bg: rgba(16, 185, 129, 0.14);
      --exact: #38bdf8;
      --exact-bg: rgba(56, 189, 248, 0.14);
      --similar: #f59e0b;
      --similar-bg: rgba(245, 158, 11, 0.15);
      --danger: #ef4444;
      --danger-bg: rgba(239, 68, 68, 0.16);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
      padding-bottom: 92px;
    }
    .container { max-width: 1360px; margin: 0 auto; padding: 18px 20px; }
    header {
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
      gap: 12px; padding-bottom: 14px; border-bottom: 1px solid var(--border);
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .brand-icon {
      width: 40px; height: 40px; border-radius: 10px;
      background: linear-gradient(135deg, #3b82f6, #10b981);
      display: flex; align-items: center; justify-content: center;
      font-weight: 800; font-size: 18px; color: #fff;
    }
    .brand-title-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .brand h1 { margin: 0; font-size: 19px; font-weight: 700; }
    .version-badge {
      font-size: 11.5px; font-weight: 700; padding: 1px 8px; border-radius: 99px;
      background: rgba(59, 130, 246, 0.18); border: 1px solid rgba(59, 130, 246, 0.45);
      color: #93c5fd; font-family: ui-monospace, Consolas, monospace;
    }
    .brand p { margin: 2px 0 0; font-size: 12px; color: var(--muted); }
    .dir-pills { display: flex; flex-wrap: wrap; gap: 8px; font-size: 12px; align-items: center; }
    .pill {
      background: var(--panel); border: 1px solid var(--border);
      padding: 5px 10px; border-radius: 6px; color: var(--muted);
    }
    .pill code { color: #e2e8f0; font-family: ui-monospace, Consolas, monospace; }

    .control-panel {
      margin-top: 16px; background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 14px 16px;
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 14px;
    }
    .params-group { display: flex; flex-wrap: wrap; align-items: center; gap: 14px; font-size: 13px; }
    .param-item { display: flex; align-items: center; gap: 6px; color: var(--muted); }
    .param-item input {
      width: 68px; padding: 5px 8px; border-radius: 6px; border: 1px solid var(--border);
      background: var(--bg); color: var(--text); font-size: 13px; text-align: center;
    }
    .btn {
      cursor: pointer; border: 1px solid transparent; border-radius: 7px;
      padding: 8px 14px; font-size: 13px; font-weight: 600;
      display: inline-flex; align-items: center; gap: 6px; transition: filter 0.15s;
      color: var(--text); background: var(--panel-alt); border-color: var(--border);
    }
    .btn:hover:not(:disabled) { filter: brightness(1.12); }
    .btn:disabled { opacity: 0.5; cursor: not-allowed; }
    .btn-primary { background: var(--primary); border-color: var(--primary); color: #fff; }
    .btn-primary:hover:not(:disabled) { background: var(--primary-hover); }
    .btn-resume { background: #059669; border-color: #10b981; color: #fff; }
    .btn-keep { background: rgba(16, 185, 129, 0.2); border-color: #059669; color: #34d399; }
    .btn-danger { background: #dc2626; border-color: #dc2626; color: #fff; }

    .progress-wrap {
      margin-top: 12px; background: var(--panel); border: 1px solid var(--border);
      border-radius: 8px; padding: 10px 14px; display: none;
    }
    .progress-wrap.active { display: block; }
    .progress-wrap.cleanup-progress { border-color: rgba(16, 185, 129, 0.55); background: rgba(30, 41, 59, 0.95); }
    .progress-top { display: flex; justify-content: space-between; gap: 12px; font-size: 13px; margin-bottom: 6px; flex-wrap: wrap; }
    .progress-phase-text { word-break: break-all; max-width: 72%; }
    .progress-bar-bg { height: 8px; background: var(--bg); border-radius: 99px; overflow: hidden; }
    .progress-bar-fill {
      height: 100%; width: 0%; background: linear-gradient(90deg, #3b82f6, #10b981);
      transition: none;
    }
    .progress-bar-fill.is-interrupted {
      background: linear-gradient(90deg, #f59e0b, #ef4444);
    }
    .progress-bar-fill.is-cleanup {
      background: linear-gradient(90deg, #10b981, #38bdf8);
    }

    .interrupt-banner {
      margin-top: 12px; background: rgba(245, 158, 11, 0.11);
      border: 1px solid rgba(245, 158, 11, 0.48); border-radius: 9px;
      padding: 12px 15px; font-size: 12.5px; color: #fde68a; display: none;
    }
    .interrupt-banner.active { display: block; }
    .interrupt-banner-top {
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 6px;
    }
    .interrupt-banner-title { font-size: 13.5px; font-weight: 700; color: #fbbf24; }
    .interrupt-meta { color: #e2e8f0; line-height: 1.65; }
    .interrupt-meta code { background: rgba(15, 23, 42, 0.65); padding: 1px 6px; border-radius: 4px; color: #93c5fd; }

    .stats-grid {
      margin-top: 14px; display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px;
    }
    .stat-card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 12px 14px;
    }
    .stat-label { font-size: 12px; color: var(--muted); }
    .stat-value { font-size: 22px; font-weight: 700; margin-top: 4px; }
    .stat-sub { font-size: 12px; color: var(--muted); margin-top: 2px; }

    .toolbar {
      margin-top: 16px; background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 12px 14px;
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px;
    }
    .tabs { display: flex; gap: 6px; flex-wrap: wrap; }
    .tab-btn {
      padding: 6px 12px; border-radius: 6px; font-size: 13px; cursor: pointer;
      background: var(--bg); color: var(--muted); border: 1px solid var(--border);
    }
    .tab-btn.active { background: var(--primary); color: #fff; border-color: var(--primary); font-weight: 600; }
    .filter-inputs { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .search-input, .sort-select {
      padding: 6px 10px; border-radius: 6px; border: 1px solid var(--border);
      background: var(--bg); color: var(--text); font-size: 13px;
    }
    .search-input { width: 220px; }

    .groups-container { margin-top: 16px; display: flex; flex-direction: column; gap: 16px; }
    .group-card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; overflow: hidden;
    }
    .group-card.all-selected-warn { border-color: var(--danger); box-shadow: 0 0 0 1px var(--danger); }
    .group-header {
      background: var(--panel-alt); padding: 10px 16px;
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
      gap: 10px; border-bottom: 1px solid var(--border);
    }
    .group-title-area { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
    .badge {
      font-size: 12px; font-weight: 600; padding: 2px 9px; border-radius: 99px;
      display: inline-flex; align-items: center; gap: 4px;
    }
    .badge-exact { background: var(--exact-bg); color: var(--exact); border: 1px solid rgba(56, 189, 248, 0.35); }
    .badge-similar { background: var(--similar-bg); color: var(--similar); border: 1px solid rgba(245, 158, 11, 0.35); }
    .badge-keep { background: var(--keep-bg); color: #34d399; border: 1px solid rgba(16, 185, 129, 0.4); }
    .badge-warn { background: var(--danger-bg); color: #fca5a5; border: 1px solid rgba(239, 68, 68, 0.4); }
    .group-meta { font-size: 12px; color: var(--muted); }

    .file-row {
      padding: 12px 16px; border-bottom: 1px solid rgba(51, 65, 85, 0.65);
      transition: background 0.12s;
    }
    .file-row:last-child { border-bottom: none; }
    .file-row.is-keep { background: rgba(16, 185, 129, 0.04); }
    .file-row.is-checked { background: rgba(239, 68, 68, 0.07); }
    .file-main {
      display: grid; grid-template-columns: 28px 1fr auto; gap: 10px; align-items: start;
    }
    .file-checkbox { width: 18px; height: 18px; margin-top: 3px; cursor: pointer; accent-color: #ef4444; }
    .file-name-line { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .file-name { font-weight: 600; font-size: 14px; color: #f8fafc; word-break: break-all; }
    .file-path {
      font-size: 12px; color: var(--muted); font-family: ui-monospace, Consolas, monospace;
      margin-top: 2px; word-break: break-all;
    }
    .file-metrics {
      display: flex; flex-wrap: wrap; align-items: center; gap: 14px;
      margin-top: 7px; font-size: 12px; color: #cbd5e1;
    }
    .char-bar-wrap {
      display: inline-flex; align-items: center; gap: 7px; min-width: 170px;
    }
    .char-bar {
      width: 80px; height: 6px; background: var(--bg); border-radius: 99px; overflow: hidden;
    }
    .char-bar-inner { height: 100%; background: #3b82f6; border-radius: 99px; }
    .is-keep .char-bar-inner { background: #10b981; }

    .preview-grid {
      margin-top: 9px; margin-left: 38px;
      display: grid; grid-template-columns: 1fr 1fr; gap: 10px;
    }
    @media (max-width: 820px) { .preview-grid { grid-template-columns: 1fr; margin-left: 0; } }
    .preview-box {
      background: rgba(15, 23, 42, 0.65); border: 1px solid rgba(51, 65, 85, 0.8);
      border-radius: 6px; padding: 7px 10px; font-size: 12px; color: #cbd5e1;
    }
    .preview-box-title {
      font-size: 11px; color: var(--muted); font-weight: 600; margin-bottom: 3px;
      display: flex; justify-content: space-between;
    }
    .preview-text {
      white-space: pre-wrap; word-break: break-all; max-height: 74px; overflow-y: auto;
      font-family: "PingFang SC", "Microsoft YaHei", sans-serif; line-height: 1.45;
    }

    .sticky-footer {
      position: fixed; bottom: 0; left: 0; right: 0; z-index: 50;
      background: rgba(15, 23, 42, 0.94); backdrop-filter: blur(8px);
      border-top: 1px solid var(--border); padding: 12px 20px;
    }
    .sticky-inner {
      max-width: 1360px; margin: 0 auto;
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px;
    }
    .selection-info { font-size: 13px; }
    .selection-info strong { color: #f8fafc; font-size: 15px; }
    .action-btns { display: flex; flex-wrap: wrap; gap: 8px; }

    .empty-state {
      margin-top: 20px; background: var(--panel); border: 1px dashed var(--border);
      border-radius: 10px; padding: 42px 20px; text-align: center; color: var(--muted);
    }
    .pagination {
      margin-top: 16px; display: flex; justify-content: center; align-items: center; gap: 10px;
    }

    .modal-backdrop {
      position: fixed; inset: 0; background: rgba(2, 6, 23, 0.82);
      display: none; align-items: center; justify-content: center; z-index: 100; padding: 16px;
    }
    .modal-backdrop.open { display: flex; }
    .modal {
      background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
      width: 100%; max-width: 1180px; max-height: 88vh; display: flex; flex-direction: column;
      overflow: hidden;
    }
    #compareModal { padding: 10px; }
    #compareModal .modal.compare-modal-full {
      max-width: 97vw; width: 97vw; height: 93vh; max-height: 93vh;
    }
    body.standalone-compare { overflow: hidden; }
    body.standalone-compare > .container,
    body.standalone-compare > .sticky-footer { display: none !important; }
    body.standalone-compare #compareModal {
      display: flex !important; padding: 0; background: var(--bg);
    }
    body.standalone-compare #compareModal .modal.compare-modal-full {
      max-width: 100vw; width: 100vw; height: 100vh; max-height: 100vh;
      border: none; border-radius: 0;
    }
    .modal-header {
      padding: 11px 16px; background: var(--panel-alt); border-bottom: 1px solid var(--border);
      display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap;
    }
    .modal-header h3 { margin: 0; font-size: 15.5px; display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
    .modal-body { padding: 16px 18px; overflow-y: auto; flex: 1; }
    #compareModal .modal-body.compare-body-full {
      padding: 0; overflow: hidden; display: flex; flex-direction: column; flex: 1; min-height: 0;
    }
    .file-name-link {
      color: #f8fafc; text-decoration: none; font-weight: 600; font-size: 14px; word-break: break-all;
    }
    .file-name-link:hover { color: #60a5fa; text-decoration: underline; }
    .row-actions { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; justify-content: flex-end; }
    .cmp-toolbar {
      padding: 8px 14px; background: rgba(15, 23, 42, 0.85); border-bottom: 1px solid var(--border);
      display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap;
      font-size: 12.5px;
    }
    .cmp-tool-group { display: flex; align-items: center; gap: 7px; flex-wrap: wrap; }
    .cmp-select, .cmp-search-inp {
      background: var(--bg); color: var(--text); border: 1px solid var(--border);
      border-radius: 6px; padding: 4px 8px; font-size: 12px;
    }
    .cmp-select { max-width: 210px; }
    .cmp-search-inp { width: 165px; }
    .cmp-cols-full {
      display: grid; grid-template-columns: 1fr 1fr; gap: 0; flex: 1; min-height: 0; overflow: hidden;
    }
    @media (max-width: 860px) {
      .cmp-cols-full { grid-template-columns: 1fr; grid-template-rows: 1fr 1fr; }
    }
    .cmp-pane-full {
      display: flex; flex-direction: column; min-height: 0; min-width: 0;
      border-right: 1px solid var(--border); background: #0b1220;
    }
    .cmp-pane-full:last-child { border-right: none; }
    .cmp-pane-head {
      padding: 8px 12px; background: rgba(30, 41, 59, 0.72); border-bottom: 1px solid var(--border);
      display: flex; align-items: flex-start; justify-content: space-between; gap: 8px; flex-wrap: wrap;
    }
    .cmp-pane-scroll {
      flex: 1; min-height: 0; overflow-y: auto; padding: 6px 0 18px;
      font-family: "PingFang SC", "Microsoft YaHei", ui-monospace, Consolas, sans-serif;
      font-size: 13.5px; line-height: 1.65; color: #e2e8f0;
    }
    .txt-line {
      display: grid; grid-template-columns: 54px 1fr; gap: 8px; padding: 1px 12px 1px 6px;
      border-left: 3px solid transparent;
    }
    .txt-line:hover { background: rgba(59, 130, 246, 0.08); }
    .txt-ln {
      color: #64748b; font-size: 11.5px; font-family: ui-monospace, Consolas, monospace;
      text-align: right; user-select: none; padding-top: 1px;
    }
    .txt-tx { white-space: pre-wrap; word-break: break-all; min-height: 1.4em; }
    .txt-line.is-diff {
      background: rgba(245, 158, 11, 0.11); border-left-color: #f59e0b;
    }
    .txt-line.is-diff-keep {
      background: rgba(16, 185, 129, 0.10); border-left-color: #10b981;
    }
    .txt-line.is-focus-line {
      background: rgba(59, 130, 246, 0.24) !important; border-left-color: #60a5fa !important;
    }
    .cmp-mark {
      background: #f59e0b; color: #0f172a; padding: 0 2px; border-radius: 3px; font-weight: 600;
    }
    .cmp-chunk-nav {
      padding: 8px 14px; text-align: center;
    }
    .log-table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
    .log-table th, .log-table td {
      text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border);
      word-break: break-all;
    }
    .log-table th { color: var(--muted); font-weight: 600; background: rgba(15, 23, 42, 0.5); }
    .toast {
      position: fixed; top: 18px; right: 18px; z-index: 200;
      background: #1e293b; border: 1px solid #475569; color: #f8fafc;
      padding: 10px 16px; border-radius: 8px; font-size: 13px;
      box-shadow: 0 10px 25px rgba(0,0,0,0.4); display: none;
    }
    .toast.show { display: block; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="brand">
        <div class="brand-icon">TXT</div>
        <div>
          <div class="brand-title-row">
            <h1>NAS 小说查重与安全清理</h1>
            <span class="version-badge" id="appVersionBadge" title="当前服务端运行版本">v--</span>
          </div>
          <p>10万+书库低内存引擎 · 离线简繁通配 · Discuz! 清洗 · 断点续传 · 零永久删除安全隔离</p>
        </div>
      </div>
      <div class="dir-pills">
        <span class="pill">扫描目录: <code id="cfgScanDir">加载中...</code></span>
        <span class="pill">隔离回收目录: <code id="cfgQuarantineDir">加载中...</code></span>
        <button class="btn" onclick="openHistoryModal()">📜 扫描运行记录</button>
        <button class="btn" onclick="openLogsModal()">📋 隔离记录与还原</button>
      </div>
    </header>

    <!-- 扫描参数与触发面板 -->
    <section class="control-panel">
      <div class="params-group">
        <label class="param-item" title="短版本有多少比例的正文出现在长版本中时判定为同一部小说的新旧/子集版本">
          包含度阈值(%)
          <input type="number" id="inpContain" min="50" max="99" step="1" value="80" />
        </label>
        <label class="param-item" title="两篇小说整体内容指纹重合比例达到该值时判定为高相似版本">
          相似度阈值(%)
          <input type="number" id="inpSim" min="50" max="99" step="1" value="75" />
        </label>
        <label class="param-item" title="参与高相似/包含匹配的最低有效字数（低于此字数仅参与100%完全重复匹配）">
          最小匹配字数
          <input type="number" id="inpMinChars" min="20" max="2000" step="10" value="80" />
        </label>
        <label class="param-item" style="cursor:pointer;" title="开启后在提取指纹与比对前将繁体字/港台异体字离线归一化为简体（绝不修改原小说文件）">
          <input type="checkbox" id="chkEnableT2S" checked style="width:auto;" />
          简繁通配查重
        </label>
        <label class="param-item" style="cursor:pointer;" title="可选在列表卡片下方展开简短首尾摘要；对比重复项可直接使用右侧“打开TXT全文对比”或“直开TXT”">
          <input type="checkbox" id="chkShowPreview" onchange="renderGroups()" style="width:auto;" />
          展开列表首尾摘要
        </label>
      </div>
      <div style="display:flex; gap:8px; flex-wrap:wrap;">
        <button class="btn" id="btnStopScan" style="display:none; border-color:#f59e0b; color:#fcd34d;" onclick="stopScan()">⏹ 停止并保存断点</button>
        <button class="btn btn-resume" id="btnResumeScan" style="display:none;" onclick="startScan(true)">▶️ 接着断点继续扫描</button>
        <button class="btn btn-primary" id="btnStartScan" onclick="startScan(false)">🔍 开始全量扫描</button>
      </div>
    </section>

    <!-- 扫描实时进度条 -->
    <div class="progress-wrap" id="progressWrap">
      <div class="progress-top">
        <span class="progress-phase-text" id="progressPhase">准备扫描…</span>
        <span id="progressCount" style="font-variant-numeric: tabular-nums;">0 / 0 (0.0%) · 已耗时 0s</span>
      </div>
      <div class="progress-bar-bg">
        <div class="progress-bar-fill" id="progressFill"></div>
      </div>
    </div>

    <!-- 安全隔离回收实时进度条 -->
    <div class="progress-wrap cleanup-progress" id="cleanupProgressWrap">
      <div class="progress-top">
        <span class="progress-phase-text" id="cleanupProgressPhase">准备安全隔离移动…</span>
        <span id="cleanupProgressCount" style="font-variant-numeric: tabular-nums;">0 / 0 (0.0%) · 已耗时 0s</span>
      </div>
      <div class="progress-bar-bg">
        <div class="progress-bar-fill is-cleanup" id="cleanupProgressFill"></div>
      </div>
    </div>

    <!-- 中断/未完成恢复与断点续传提示面板 -->
    <div class="interrupt-banner" id="interruptBanner">
      <div class="interrupt-banner-top">
        <div class="interrupt-banner-title">⚠️ 上次扫描已中断 / 未完成（已保留阶段性结果与断点指纹库）</div>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button class="btn btn-resume" style="padding:5px 11px;font-size:12.5px;" onclick="startScan(true)">▶️ 接着断点继续扫描</button>
          <button class="btn" style="padding:5px 11px;font-size:12.5px;" onclick="startScan(false)">🔄 重新全量扫描</button>
        </div>
      </div>
      <div class="interrupt-meta" id="interruptMeta"></div>
    </div>

    <!-- 统计概览卡片 -->
    <section class="stats-grid">
      <div class="stat-card">
        <div class="stat-label">已扫描 .txt 总数</div>
        <div class="stat-value" id="stTotalFiles">0</div>
        <div class="stat-sub" id="stTotalBytes">总大小 0 B</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">完全重复组 (100%一致/包含)</div>
        <div class="stat-value" style="color:var(--exact);" id="stExactGroups">0</div>
        <div class="stat-sub">正文完全一致，或旧版 100% 包含于推荐项</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">高相似 / 新旧包含组</div>
        <div class="stat-value" style="color:var(--similar);" id="stSimilarGroups">0</div>
        <div class="stat-sub">连载旧版包含于新版或轻微校对版</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">可安全清理冗余项</div>
        <div class="stat-value" style="color:var(--keep);" id="stRemovableFiles">0</div>
        <div class="stat-sub" id="stRemovableBytes">预计可释放 0 B</div>
      </div>
    </section>

    <!-- 分类筛选与搜索栏 -->
    <section class="toolbar">
      <div class="tabs">
        <button class="tab-btn active" data-tab="all" onclick="switchTab('all')">全部重复组 (<span id="tabCntAll">0</span>)</button>
        <button class="tab-btn" data-tab="exact" onclick="switchTab('exact')">完全重复组 (<span id="tabCntExact">0</span>)</button>
        <button class="tab-btn" data-tab="similar" onclick="switchTab('similar')">高相似/包含组 (<span id="tabCntSimilar">0</span>)</button>
      </div>
      <div class="filter-inputs">
        <input type="text" class="search-input" id="inpSearch" placeholder="搜索文件名 / 路径 / 摘要关键字…" oninput="onFilterChange()" />
        <select class="sort-select" id="selSort" onchange="onFilterChange()">
          <option value="default">排序：默认（完全重复优先 + 可释放空间）</option>
          <option value="similarity_desc">排序：按相似度从高到低</option>
          <option value="similarity_asc">排序：按相似度从低到高</option>
          <option value="bytes">排序：可释放空间从大到小</option>
          <option value="chars">排序：小说有效字数从多到少</option>
          <option value="count">排序：组内重复文件数从多到少</option>
        </select>
      </div>
    </section>

    <!-- 分组结果区 -->
    <main id="groupsArea">
      <div class="empty-state">尚未执行扫描，请点击上方 <strong>“开始全量扫描”</strong> 按钮检测目录中的重复小说。</div>
    </main>
    <div class="pagination" id="paginationArea"></div>
  </div>

  <!-- 底部悬浮批量勾选与隔离清理栏 -->
  <div class="sticky-footer">
    <div class="sticky-inner">
      <div class="selection-info">
        已勾选待移入隔离回收目录：<strong id="selCount">0</strong> 个文件（预计腾出 <strong id="selBytes">0 B</strong>）
        <span id="selWarnText" style="color:#fca5a5; margin-left:8px;"></span>
      </div>
      <div class="action-btns">
        <button class="btn btn-keep" onclick="selectRecommended('all')">✨ 一键按推荐勾选全部重复项</button>
        <button class="btn" onclick="selectRecommended('exact')">🎯 仅勾选“完全重复”项</button>
        <button class="btn" onclick="clearSelection()">取消全选</button>
        <button class="btn btn-danger" id="btnCleanup" disabled onclick="executeCleanup()">🛡️ 安全移入隔离回收目录</button>
      </div>
    </div>
  </div>

  <!-- 全屏双栏 TXT 全文并排对比阅读器 -->
  <div class="modal-backdrop" id="compareModal" onclick="if(event.target===this && !document.body.classList.contains('standalone-compare'))closeCompareModal()">
    <div class="modal compare-modal-full">
      <div class="modal-header">
        <h3>
          <span>📖 TXT 全文并排对比阅读器</span>
          <span class="badge badge-exact" id="cmpDiffSummaryBadge" style="font-weight:500;">加载中…</span>
        </h3>
        <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
          <a class="btn" id="btnCmpStandaloneTab" href="#" target="_blank" rel="noopener" style="padding:5px 10px;font-size:12.5px;text-decoration:none;">↗ 新标签页全屏对比</a>
          <button class="btn" onclick="closeCompareModal()" style="padding:5px 11px;">✕ 关闭</button>
        </div>
      </div>
      <div class="modal-body compare-body-full" id="compareBody">加载中…</div>
    </div>
  </div>

  <!-- 隔离操作日志与一键还原弹窗 -->
  <div class="modal-backdrop" id="logsModal" onclick="if(event.target===this)closeLogsModal()">
    <div class="modal">
      <div class="modal-header">
        <h3>📋 隔离回收审计日志（支持一键无损还原）</h3>
        <button class="btn" onclick="closeLogsModal()">✕ 关闭</button>
      </div>
      <div class="modal-body" id="logsBody">加载中…</div>
    </div>
  </div>

  <!-- 扫描运行与中断历史记录弹窗 -->
  <div class="modal-backdrop" id="historyModal" onclick="if(event.target===this)closeHistoryModal()">
    <div class="modal">
      <div class="modal-header">
        <h3>📜 本地扫描运行、断点续扫与中断恢复记录</h3>
        <button class="btn" onclick="closeHistoryModal()">✕ 关闭</button>
      </div>
      <div class="modal-body" id="historyBody">加载中…</div>
    </div>
  </div>

  <div class="toast" id="toastBox"></div>

  <script>
    let allGroups = [];
    let selectedPaths = new Set();
    let currentTab = 'all';
    let currentPage = 1;
    const PAGE_SIZE = 25;

    let pollTimer = null;
    let clockTimer = null;
    let latestStatus = null;
    let lastLoadedScanKey = '';
    let liveElapsedBaseSec = 0;
    let liveElapsedAnchorMs = 0;
    let lastMonotonicSec = 0;

    let cleanupPollTimer = null;
    let cleanupClockTimer = null;
    let latestCleanupStatus = null;
    let cleanupElapsedBaseSec = 0;
    let cleanupElapsedAnchorMs = 0;
    let cleanupLastMonotonicSec = 0;

    function formatBytes(bytes) {
      if (!bytes || bytes <= 0) return '0 B';
      const units = ['B', 'KB', 'MB', 'GB'];
      let i = 0, val = bytes;
      while (val >= 1024 && i < units.length - 1) { val /= 1024; i++; }
      return `${val.toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
    }

    // 标准六十进制真实流逝时间格式化（59s -> 1m 00s -> 1m 01s ... -> 1h 00m 00s）
    function formatDuration(seconds) {
      const totalSec = Math.max(0, Math.floor(Number(seconds) || 0));
      if (totalSec < 60) return `${totalSec}s`;
      const mins = Math.floor(totalSec / 60);
      const secStr = String(totalSec % 60).padStart(2, '0');
      if (mins < 60) return `${mins}m ${secStr}s`;
      const hours = Math.floor(mins / 60);
      const minStr = String(mins % 60).padStart(2, '0');
      return `${hours}h ${minStr}m ${secStr}s`;
    }

    function escapeHtml(s) {
      if (s === null || s === undefined) return '';
      return String(s)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;')
        .replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function showToast(msg, duration = 3600) {
      const box = document.getElementById('toastBox');
      box.textContent = msg;
      box.classList.add('show');
      clearTimeout(box._t);
      box._t = setTimeout(() => box.classList.remove('show'), duration);
    }

    function setVersionBadge(ver) {
      if (!ver) return;
      const cleanVer = String(ver).replace(/^v/i, '');
      document.getElementById('appVersionBadge').textContent = `v${cleanVer}`;
    }

    async function loadConfig() {
      const res = await fetch('/api/config');
      const cfg = await res.json();
      setVersionBadge(cfg.version);
      document.getElementById('cfgScanDir').textContent = cfg.scan_dir;
      document.getElementById('cfgQuarantineDir').textContent = cfg.quarantine_dir;
      document.getElementById('inpContain').value = Math.round(cfg.default_containment * 100);
      document.getElementById('inpSim').value = Math.round(cfg.default_similarity * 100);
      document.getElementById('inpMinChars').value = cfg.default_min_chars;
      document.getElementById('chkEnableT2S').checked = cfg.default_enable_t2s !== false;
    }

    // ---------- 扫描真实计时与状态轮询 ----------

    function startLiveClock(initialSec) {
      liveElapsedBaseSec = Math.max(0, Number(initialSec) || 0);
      liveElapsedAnchorMs = performance.now();
      if (Math.floor(liveElapsedBaseSec) > lastMonotonicSec) {
        lastMonotonicSec = Math.floor(liveElapsedBaseSec);
      }
      if (clockTimer) return;
      clockTimer = setInterval(() => {
        if (!latestStatus || latestStatus.state !== 'running') {
          stopLiveClock();
          return;
        }
        const computedSec = Math.floor(liveElapsedBaseSec + (performance.now() - liveElapsedAnchorMs) / 1000);
        if (computedSec > lastMonotonicSec) {
          lastMonotonicSec = computedSec;
        }
        const pct = Math.min(100, Math.max(0, Number(latestStatus.progress_pct) || 0));
        document.getElementById('progressCount').textContent =
          `已处理 ${(latestStatus.processed || 0).toLocaleString()} / ${(latestStatus.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 已耗时 ${formatDuration(lastMonotonicSec)}`;
      }, 250);
    }

    function stopLiveClock() {
      if (clockTimer) {
        clearInterval(clockTimer);
        clockTimer = null;
      }
    }

    async function startScan(isResume = false) {
      const contain = Number(document.getElementById('inpContain').value || 80) / 100;
      const sim = Number(document.getElementById('inpSim').value || 75) / 100;
      const minChars = Number(document.getElementById('inpMinChars').value || 80);
      const enableT2S = document.getElementById('chkEnableT2S').checked;

      document.getElementById('btnStartScan').disabled = true;
      document.getElementById('btnResumeScan').disabled = true;
      const res = await fetch('/api/scan/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          resume: Boolean(isResume),
          containment_threshold: contain,
          similarity_threshold: sim,
          min_effective_chars: minChars,
          enable_t2s: enableT2S
        })
      });
      const data = await res.json();
      if (!res.ok) {
        showToast(data.error || '启动扫描失败');
        document.getElementById('btnStartScan').disabled = false;
        document.getElementById('btnResumeScan').disabled = false;
        return;
      }
      selectedPaths.clear();
      lastMonotonicSec = isResume && data.status ? Math.floor(Number(data.status.elapsed_sec) || 0) : 0;
      lastLoadedScanKey = '';
      if (!isResume) {
        allGroups = [];
        updateTabCounts();
        renderGroups();
      }
      updateSelectionBar();
      beginPolling();
    }

    async function stopScan() {
      const btn = document.getElementById('btnStopScan');
      btn.disabled = true;
      try {
        const res = await fetch('/api/scan/stop', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ reason: '用户在 WebUI 手动点击停止并保存断点' })
        });
        const data = await res.json();
        showToast(data.message || data.error || '已发送停止请求');
      } catch (e) {
        showToast('停止请求失败: ' + e.message);
      }
    }

    function beginPolling() {
      if (pollTimer) clearInterval(pollTimer);
      pollStatus();
      pollTimer = setInterval(pollStatus, 600);
    }

    async function pollStatus() {
      try {
        const res = await fetch('/api/scan/status');
        const st = await res.json();
        if (st.version) setVersionBadge(st.version);
        renderStatus(st);

        const snapKey = `${st.scan_id}:${st.state}:${st.snapshot_seq || 0}`;
        if (st.state === 'running') {
          document.getElementById('btnStartScan').disabled = true;
          document.getElementById('btnResumeScan').style.display = 'none';
          const stopBtn = document.getElementById('btnStopScan');
          stopBtn.style.display = 'inline-flex';
          stopBtn.disabled = false;
          if ((st.snapshot_seq || 0) > 0 && snapKey !== lastLoadedScanKey) {
            lastLoadedScanKey = snapKey;
            await fetchResults(false);
          }
        } else {
          document.getElementById('btnStartScan').disabled = false;
          document.getElementById('btnStartScan').textContent =
            (st.state === 'interrupted' || st.state === 'error') ? '🔄 重新全量扫描' : '🔍 开始全量扫描';
          document.getElementById('btnStopScan').style.display = 'none';
          const resumeBtn = document.getElementById('btnResumeScan');
          if (st.can_resume && (st.state === 'interrupted' || st.state === 'error')) {
            resumeBtn.style.display = 'inline-flex';
            resumeBtn.disabled = false;
          } else {
            resumeBtn.style.display = 'none';
          }
          if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
          if ((st.state === 'completed' || st.state === 'interrupted' || st.state === 'error') && snapKey !== lastLoadedScanKey) {
            lastLoadedScanKey = snapKey;
            await fetchResults(true);
          }
        }
      } catch (e) {
        console.error(e);
      }
    }

    function renderStatus(st) {
      latestStatus = st;
      const wrap = document.getElementById('progressWrap');
      const fill = document.getElementById('progressFill');
      const banner = document.getElementById('interruptBanner');
      const bannerMeta = document.getElementById('interruptMeta');
      const pct = Math.min(100, Math.max(0, Number(st.progress_pct) || 0));

      if (st.state === 'running') {
        wrap.classList.add('active');
        fill.classList.remove('is-interrupted');
        banner.classList.remove('active');
        document.getElementById('progressPhase').textContent = st.phase;
        fill.style.width = `${pct}%`;

        const backendSec = Math.max(0, Number(st.elapsed_sec) || 0);
        liveElapsedBaseSec = backendSec;
        liveElapsedAnchorMs = performance.now();
        if (Math.floor(backendSec) > lastMonotonicSec) {
          lastMonotonicSec = Math.floor(backendSec);
        }
        startLiveClock(backendSec);
        document.getElementById('progressCount').textContent =
          `已处理 ${(st.processed || 0).toLocaleString()} / ${(st.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 已耗时 ${formatDuration(lastMonotonicSec)}`;
      } else if (st.state === 'completed') {
        stopLiveClock();
        wrap.classList.add('active');
        fill.classList.remove('is-interrupted');
        banner.classList.remove('active');
        document.getElementById('progressPhase').textContent = st.phase;
        document.getElementById('progressCount').textContent =
          `${(st.processed || st.total || 0).toLocaleString()} / ${(st.total || 0).toLocaleString()} (100%) · 总耗时 ${st.elapsed_display || formatDuration(st.elapsed_sec)}`;
        fill.style.width = '100%';
      } else if (st.state === 'interrupted' || st.state === 'error') {
        stopLiveClock();
        wrap.classList.add('active');
        fill.classList.add('is-interrupted');
        fill.style.width = `${pct}%`;
        document.getElementById('progressPhase').textContent = st.phase || '扫描已中断/未完成';
        document.getElementById('progressCount').textContent =
          `中断于 ${(st.processed || 0).toLocaleString()} / ${(st.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 已耗时 ${st.elapsed_display || formatDuration(st.elapsed_sec)}`;

        banner.classList.add('active');
        const lastFileHtml = st.last_file ? `<code>${escapeHtml(st.last_file)}</code>` : '<code>无</code>';
        const snapAtHtml = st.last_snapshot_at ? escapeHtml(st.last_snapshot_at) : '未记录';
        const intrAtHtml = st.interrupted_at ? escapeHtml(st.interrupted_at) : '未知';
        const reasonHtml = escapeHtml(st.interrupt_reason || st.error || '扫描未完成即中断');
        bannerMeta.innerHTML =
          `<div>• <strong>中断时间</strong>：${intrAtHtml} &nbsp;|&nbsp; <strong>最后快照时间</strong>：${snapAtHtml} &nbsp;|&nbsp; <strong>断点进度</strong>：${(st.processed || 0).toLocaleString()} / ${(st.total || 0).toLocaleString()} (${pct.toFixed(1)}%)</div>` +
          `<div>• <strong>最后处理文件</strong>：${lastFileHtml} &nbsp;|&nbsp; <strong>所处阶段</strong>：${escapeHtml(st.last_phase || '-')}</div>` +
          `<div>• <strong>中断原因 / 诊断摘要</strong>：${reasonHtml}</div>` +
          `<div style="margin-top:4px;color:#cbd5e1;">💡 点击<strong>“接着断点继续扫描”</strong>将自动跳过未变更的已扫文件并剔除已清理文件，接着未完成部分继续；你也可先对下方已保留的重复组执行<strong>安全移入隔离回收目录</strong>。</div>`;
      } else {
        stopLiveClock();
        banner.classList.remove('active');
      }

      const sum = st.summary || {};
      document.getElementById('stTotalFiles').textContent = (sum.total_txt_files || 0).toLocaleString();
      document.getElementById('stTotalBytes').textContent = `总大小 ${formatBytes(sum.total_txt_bytes || 0)}`;
      document.getElementById('stExactGroups').textContent = (sum.exact_groups || 0).toLocaleString();
      document.getElementById('stSimilarGroups').textContent = (sum.similar_groups || 0).toLocaleString();
      document.getElementById('stRemovableFiles').textContent = (sum.removable_files || 0).toLocaleString();
      document.getElementById('stRemovableBytes').textContent = `预计可释放 ${formatBytes(sum.removable_bytes || 0)}`;
      updateSelectionBar();
    }

    // ---------- 安全隔离回收实时进度条与计时 ----------

    function startCleanupClock(initialSec) {
      cleanupElapsedBaseSec = Math.max(0, Number(initialSec) || 0);
      cleanupElapsedAnchorMs = performance.now();
      if (Math.floor(cleanupElapsedBaseSec) > cleanupLastMonotonicSec) {
        cleanupLastMonotonicSec = Math.floor(cleanupElapsedBaseSec);
      }
      if (cleanupClockTimer) return;
      cleanupClockTimer = setInterval(() => {
        if (!latestCleanupStatus || latestCleanupStatus.state !== 'running') {
          stopCleanupClock();
          return;
        }
        const computedSec = Math.floor(cleanupElapsedBaseSec + (performance.now() - cleanupElapsedAnchorMs) / 1000);
        if (computedSec > cleanupLastMonotonicSec) {
          cleanupLastMonotonicSec = computedSec;
        }
        const pct = Math.min(100, Math.max(0, Number(latestCleanupStatus.progress_pct) || 0));
        document.getElementById('cleanupProgressCount').textContent =
          `已处理 ${(latestCleanupStatus.processed || 0).toLocaleString()} / ${(latestCleanupStatus.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 已腾出 ${formatBytes(latestCleanupStatus.moved_bytes || 0)} · 已耗时 ${formatDuration(cleanupLastMonotonicSec)}`;
      }, 250);
    }

    function stopCleanupClock() {
      if (cleanupClockTimer) {
        clearInterval(cleanupClockTimer);
        cleanupClockTimer = null;
      }
    }

    function beginCleanupPolling() {
      if (cleanupPollTimer) clearInterval(cleanupPollTimer);
      pollCleanupStatus();
      cleanupPollTimer = setInterval(pollCleanupStatus, 400);
    }

    async function pollCleanupStatus() {
      try {
        const res = await fetch('/api/cleanup/status');
        const cst = await res.json();
        renderCleanupStatus(cst);
        if (cst.state !== 'running') {
          if (cleanupPollTimer) { clearInterval(cleanupPollTimer); cleanupPollTimer = null; }
          if (cst.state === 'completed' || cst.state === 'error') {
            selectedPaths.clear();
            await fetchResults(false);
            const errNote = cst.error_count > 0 ? `（另有 ${cst.error_count} 项跳过/失败）` : '';
            showToast(`✅ 安全隔离完成：成功移入 ${cst.moved_count} 个文件，腾出 ${formatBytes(cst.moved_bytes)} ${errNote}`, 4500);
          }
        }
      } catch (e) {
        console.error(e);
      }
    }

    function renderCleanupStatus(cst) {
      latestCleanupStatus = cst;
      const wrap = document.getElementById('cleanupProgressWrap');
      const fill = document.getElementById('cleanupProgressFill');
      if (!cst || cst.state === 'idle') {
        stopCleanupClock();
        updateSelectionBar();
        return;
      }

      const pct = Math.min(100, Math.max(0, Number(cst.progress_pct) || 0));
      wrap.classList.add('active');
      document.getElementById('cleanupProgressPhase').textContent = cst.phase || '正在移入隔离区…';
      fill.style.width = `${pct}%`;

      if (cst.state === 'running') {
        fill.classList.remove('is-interrupted');
        const backendSec = Math.max(0, Number(cst.elapsed_sec) || 0);
        cleanupElapsedBaseSec = backendSec;
        cleanupElapsedAnchorMs = performance.now();
        if (Math.floor(backendSec) > cleanupLastMonotonicSec) {
          cleanupLastMonotonicSec = Math.floor(backendSec);
        }
        startCleanupClock(backendSec);
        document.getElementById('cleanupProgressCount').textContent =
          `已处理 ${(cst.processed || 0).toLocaleString()} / ${(cst.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 已腾出 ${formatBytes(cst.moved_bytes || 0)} · 已耗时 ${formatDuration(cleanupLastMonotonicSec)}`;
      } else {
        stopCleanupClock();
        if (cst.state === 'error') fill.classList.add('is-interrupted');
        else fill.classList.remove('is-interrupted');
        document.getElementById('cleanupProgressCount').textContent =
          `已移动 ${(cst.moved_count || 0).toLocaleString()} / ${(cst.total || 0).toLocaleString()} (${pct.toFixed(1)}%) · 共腾出 ${formatBytes(cst.moved_bytes || 0)} · 总耗时 ${cst.elapsed_display || formatDuration(cst.elapsed_sec)}`;
      }
      updateSelectionBar();
    }

    // ---------- 结果渲染与勾选交互 ----------

    async function fetchResults(resetPage = true) {
      const res = await fetch('/api/scan/results');
      const data = await res.json();
      renderStatus(data.status);
      allGroups = data.groups || [];
      const validPaths = new Set();
      allGroups.forEach(g => g.files.forEach(f => validPaths.add(f.rel_path)));
      for (const p of Array.from(selectedPaths)) {
        if (!validPaths.has(p)) selectedPaths.delete(p);
      }
      updateTabCounts();
      if (resetPage) currentPage = 1;
      renderGroups();
      updateSelectionBar();
    }

    function updateTabCounts() {
      const exactCnt = allGroups.filter(g => g.group_type === 'exact').length;
      const simCnt = allGroups.filter(g => g.group_type === 'similar').length;
      document.getElementById('tabCntAll').textContent = allGroups.length.toLocaleString();
      document.getElementById('tabCntExact').textContent = exactCnt.toLocaleString();
      document.getElementById('tabCntSimilar').textContent = simCnt.toLocaleString();
    }

    function switchTab(tab) {
      currentTab = tab;
      currentPage = 1;
      document.querySelectorAll('.tab-btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.tab === tab);
      });
      renderGroups();
    }

    function onFilterChange() {
      currentPage = 1;
      renderGroups();
    }

    function getFilteredGroups() {
      const kw = (document.getElementById('inpSearch').value || '').trim().toLowerCase();
      const sortBy = document.getElementById('selSort').value;

      let list = allGroups.filter(g => {
        if (currentTab !== 'all' && g.group_type !== currentTab) return false;
        if (!kw) return true;
        return g.files.some(f =>
          f.filename.toLowerCase().includes(kw) ||
          f.rel_path.toLowerCase().includes(kw) ||
          f.head_preview.toLowerCase().includes(kw) ||
          f.tail_preview.toLowerCase().includes(kw)
        );
      });

      // 确定性多级 tie-breaker（同分时：完全重复组优先 -> 可释放空间 -> 最大有效字数 -> 文件数 -> 保留路径字典序）
      function tieBreakGroups(a, b) {
        const aExact = a.group_type === 'exact' ? 0 : 1;
        const bExact = b.group_type === 'exact' ? 0 : 1;
        if (aExact !== bExact) return aExact - bExact;
        if (b.removable_bytes !== a.removable_bytes) return b.removable_bytes - a.removable_bytes;
        if (b.max_effective_chars !== a.max_effective_chars) return b.max_effective_chars - a.max_effective_chars;
        if (b.files.length !== a.files.length) return b.files.length - a.files.length;
        return String(a.keep_rel_path || '').localeCompare(String(b.keep_rel_path || ''));
      }

      list = list.slice();
      if (sortBy === 'similarity_desc') {
        list.sort((a, b) => (b.max_similarity - a.max_similarity) || tieBreakGroups(a, b));
      } else if (sortBy === 'similarity_asc') {
        list.sort((a, b) => (a.max_similarity - b.max_similarity) || tieBreakGroups(a, b));
      } else if (sortBy === 'bytes') {
        list.sort((a, b) => (b.removable_bytes - a.removable_bytes) || (b.max_similarity - a.max_similarity) || tieBreakGroups(a, b));
      } else if (sortBy === 'chars') {
        list.sort((a, b) => (b.max_effective_chars - a.max_effective_chars) || (b.max_similarity - a.max_similarity) || tieBreakGroups(a, b));
      } else if (sortBy === 'count') {
        list.sort((a, b) => (b.files.length - a.files.length) || (b.max_similarity - a.max_similarity) || tieBreakGroups(a, b));
      }
      return list;
    }

    function renderGroups() {
      const area = document.getElementById('groupsArea');
      const pageArea = document.getElementById('paginationArea');
      const showPreview = document.getElementById('chkShowPreview').checked;
      const filtered = getFilteredGroups();

      if (allGroups.length === 0) {
        area.innerHTML = `<div class="empty-state">未检测到重复或高度包含的 .txt 小说文件（或尚未开始扫描）。</div>`;
        pageArea.innerHTML = '';
        return;
      }
      if (filtered.length === 0) {
        area.innerHTML = `<div class="empty-state">当前筛选条件下没有匹配的重复组。</div>`;
        pageArea.innerHTML = '';
        return;
      }

      const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
      if (currentPage > totalPages) currentPage = totalPages;
      const slice = filtered.slice((currentPage - 1) * PAGE_SIZE, currentPage * PAGE_SIZE);

      const cardsHtml = slice.map(grp => {
        const allCheckedInGroup = grp.files.every(f => selectedPaths.has(f.rel_path));
        const typeLabelText = grp.group_type_label || (grp.group_type === 'exact' ? '完全重复组' : '高相似 / 包含组');
        const typeBadge = grp.group_type === 'exact'
          ? `<span class="badge badge-exact">${escapeHtml(typeLabelText)}</span>`
          : `<span class="badge badge-similar">${escapeHtml(typeLabelText)}</span>`;
        const warnBadge = allCheckedInGroup
          ? `<span class="badge badge-warn">⚠️ 警告：该组全部文件均已被勾选，建议至少保留 1 项</span>`
          : '';

        const rowsHtml = grp.files.map(f => {
          const checked = selectedPaths.has(f.rel_path);
          const pctWidth = grp.max_effective_chars > 0
            ? Math.max(4, Math.round((f.effective_chars / grp.max_effective_chars) * 100))
            : 100;
          const isExactOrFullContain = f.relation_type === 'exact' || Number(f.containment || 0) >= 0.9995;
          const keepBadge = f.is_recommended_keep
            ? `<span class="badge badge-keep">★ 推荐保留</span>`
            : `<span class="badge ${isExactOrFullContain ? 'badge-exact' : 'badge-similar'}">${escapeHtml(f.relation_label)}</span>`;
          const errTag = f.has_decode_error
            ? `<span class="badge badge-warn">编码含损坏字符</span>`
            : '';
          const rawTxtHref = `/api/file/raw?path=${encodeURIComponent(f.rel_path)}`;
          const openTxtLink = `<a class="btn" style="padding:4px 9px;font-size:12px;text-decoration:none;" href="${rawTxtHref}" target="_blank" rel="noopener" title="在浏览器新标签页直接打开完整 TXT 原文（自动识别 GBK/UTF-8 防乱码）">📄 直开TXT</a>`;
          const compareBtn = !f.is_recommended_keep
            ? `<div class="row-actions"><button class="btn btn-primary" style="padding:4px 10px;font-size:12px;" data-keep="${escapeHtml(grp.keep_rel_path)}" data-cur="${escapeHtml(f.rel_path)}" onclick="compareFromBtn(this)">📖 打开TXT全文对比</button>${openTxtLink}</div>`
            : `<div class="row-actions">${openTxtLink}<button class="btn" style="padding:4px 9px;font-size:12px;" data-group="${grp.group_id}" onclick="selectGroupDuplicates(${grp.group_id})">仅勾选本组重复项</button></div>`;

          const previewHtml = showPreview ? `
            <div class="preview-grid">
              <div class="preview-box">
                <div class="preview-box-title"><span>开头摘要（清洗后）</span><span>SHA256: ${escapeHtml(f.exact_hash_short)}</span></div>
                <div class="preview-text">${escapeHtml(f.head_preview)}</div>
              </div>
              <div class="preview-box">
                <div class="preview-box-title"><span>结尾摘要（清洗后）</span><span>修改于 ${escapeHtml(f.mtime_str)}</span></div>
                <div class="preview-text">${escapeHtml(f.tail_preview)}</div>
              </div>
            </div>` : '';

          return `
            <div class="file-row ${f.is_recommended_keep ? 'is-keep' : ''} ${checked ? 'is-checked' : ''}">
              <div class="file-main">
                <input type="checkbox" class="file-checkbox"
                  data-path="${escapeHtml(f.rel_path)}"
                  ${checked ? 'checked' : ''}
                  onchange="toggleFileCheckbox(this)" />
                <div>
                  <div class="file-name-line">
                    <a class="file-name-link" href="${rawTxtHref}" target="_blank" rel="noopener" title="点击直接在新标签页打开完整 TXT">${escapeHtml(f.filename)}</a>
                    ${keepBadge}
                    ${errTag}
                  </div>
                  <div class="file-path">${escapeHtml(f.rel_path)}</div>
                  <div class="file-metrics">
                    <span class="char-bar-wrap" title="有效正文字符数（已剔除空白符与 Discuz! 提示）">
                      <strong>${f.effective_chars.toLocaleString()} 字</strong>
                      <span class="char-bar"><span class="char-bar-inner" style="width:${pctWidth}%"></span></span>
                    </span>
                    <span>大小: ${formatBytes(f.size_bytes)}</span>
                    <span>编码: ${escapeHtml(f.encoding)}</span>
                  </div>
                </div>
                <div>${compareBtn}</div>
              </div>
              ${previewHtml}
            </div>`;
        }).join('');

        return `
          <article class="group-card ${allCheckedInGroup ? 'all-selected-warn' : ''}">
            <div class="group-header">
              <div class="group-title-area">
                <strong>组 #${grp.group_id}</strong>
                ${typeBadge}
                <span class="group-meta">相似度 ${(Number(grp.max_similarity || 0) * 100).toFixed(1)}% · 共 ${grp.files.length} 个文件 · 最长 ${grp.max_effective_chars.toLocaleString()} 字 · 可腾出 ${formatBytes(grp.removable_bytes)}</span>
                ${warnBadge}
              </div>
            </div>
            <div>${rowsHtml}</div>
          </article>`;
      }).join('');

      area.innerHTML = `<div class="groups-container">${cardsHtml}</div>`;

      if (totalPages > 1) {
        pageArea.innerHTML = `
          <button class="btn" ${currentPage <= 1 ? 'disabled' : ''} onclick="gotoPage(${currentPage - 1})">上一页</button>
          <span style="font-size:13px;color:var(--muted);">第 ${currentPage} / ${totalPages} 页（共 ${filtered.length.toLocaleString()} 组）</span>
          <button class="btn" ${currentPage >= totalPages ? 'disabled' : ''} onclick="gotoPage(${currentPage + 1})">下一页</button>
        `;
      } else {
        pageArea.innerHTML = '';
      }
    }

    function gotoPage(p) {
      currentPage = p;
      renderGroups();
      window.scrollTo({ top: 0, behavior: 'smooth' });
    }

    function toggleFileCheckbox(el) {
      const path = el.getAttribute('data-path');
      if (el.checked) selectedPaths.add(path);
      else selectedPaths.delete(path);
      renderGroups();
      updateSelectionBar();
    }

    function selectGroupDuplicates(groupId) {
      const grp = allGroups.find(g => g.group_id === groupId);
      if (!grp) return;
      grp.files.forEach(f => {
        if (f.is_recommended_keep) selectedPaths.delete(f.rel_path);
        else selectedPaths.add(f.rel_path);
      });
      renderGroups();
      updateSelectionBar();
    }

    function selectRecommended(mode) {
      selectedPaths.clear();
      allGroups.forEach(grp => {
        if (mode === 'exact' && grp.group_type !== 'exact') return;
        grp.files.forEach(f => {
          if (!f.is_recommended_keep) selectedPaths.add(f.rel_path);
        });
      });
      renderGroups();
      updateSelectionBar();
      showToast(mode === 'exact'
        ? `已按推荐勾选全部“完全重复”冗余文件（共 ${selectedPaths.size.toLocaleString()} 项）`
        : `已按推荐勾选全部重复组冗余文件（共 ${selectedPaths.size.toLocaleString()} 项，每组均保留最完整版本）`);
    }

    function clearSelection() {
      selectedPaths.clear();
      renderGroups();
      updateSelectionBar();
    }

    function updateSelectionBar() {
      let bytes = 0;
      let groupsAllSelected = 0;
      const sizeMap = new Map();
      allGroups.forEach(g => {
        if (g.files.length > 0 && g.files.every(f => selectedPaths.has(f.rel_path))) {
          groupsAllSelected++;
        }
        g.files.forEach(f => sizeMap.set(f.rel_path, f.size_bytes));
      });
      selectedPaths.forEach(p => { bytes += (sizeMap.get(p) || 0); });

      document.getElementById('selCount').textContent = selectedPaths.size.toLocaleString();
      document.getElementById('selBytes').textContent = formatBytes(bytes);
      const isScanRunning = latestStatus && latestStatus.state === 'running';
      const isCleanupRunning = latestCleanupStatus && latestCleanupStatus.state === 'running';
      document.getElementById('btnCleanup').disabled = selectedPaths.size === 0 || isScanRunning || isCleanupRunning;

      if (isCleanupRunning) {
        document.getElementById('selWarnText').textContent = '（正在执行安全隔离移动，请查看上方隔离进度条…）';
      } else if (isScanRunning) {
        document.getElementById('selWarnText').textContent = '（扫描运行中，待完成或点击“停止并保存断点”后可执行隔离移动）';
      } else {
        document.getElementById('selWarnText').textContent = groupsAllSelected > 0
          ? `⚠️ 注意：有 ${groupsAllSelected} 个组内的文件被全部勾选！`
          : '';
      }
    }

    async function executeCleanup() {
      if (selectedPaths.size === 0) return;

      let groupsAllSelected = 0;
      allGroups.forEach(g => {
        if (g.files.length > 0 && g.files.every(f => selectedPaths.has(f.rel_path))) {
          groupsAllSelected++;
        }
      });

      let confirmMsg = `即将把选中的 ${selectedPaths.size.toLocaleString()} 个重复文件安全移动到【隔离回收目录】（保留原相对子目录层级，绝不直接永久删除）。\n\n确认执行移动吗？`;
      if (groupsAllSelected > 0) {
        confirmMsg = `⚠️ 高风险提醒：检测到有 ${groupsAllSelected} 个重复组内的【全部文件（含推荐保留项）】都被勾选！\n\n` + confirmMsg;
      }
      if (!window.confirm(confirmMsg)) return;

      const btn = document.getElementById('btnCleanup');
      btn.disabled = true;
      cleanupLastMonotonicSec = 0;
      try {
        const res = await fetch('/api/cleanup/start', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ rel_paths: Array.from(selectedPaths) })
        });
        const data = await res.json();
        if (!res.ok) {
          showToast(data.error || '启动安全隔离失败');
          updateSelectionBar();
          return;
        }
        renderCleanupStatus(data.cleanup_status);
        beginCleanupPolling();
      } catch (e) {
        showToast('请求失败: ' + e.message);
        updateSelectionBar();
      }
    }

    // ---------- 全屏双栏 TXT 全文对比阅读器 / 隔离日志还原 / 扫描历史 ----------

    const cmpState = {
      leftRel: '',
      rightRel: '',
      clean: false,
      syncScroll: true,
      highlightDiff: true,
      loadingMore: false,
      markers: null,
      left: null,
      right: null,
      focusLeftLine: null,
      focusRightLine: null,
      searchQuery: '',
      nextSearchFrom: 0,
    };
    let syncingScrollSide = null;

    function escapeRegExp(s) {
      return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    }

    function highlightEscapedLine(rawLine, kw) {
      const esc = escapeHtml(rawLine);
      if (!kw) return esc;
      const escKw = escapeHtml(kw);
      if (!escKw) return esc;
      try {
        const re = new RegExp(escapeRegExp(escKw), 'gi');
        return esc.replace(re, m => `<mark class="cmp-mark">${m}</mark>`);
      } catch (_e) {
        return esc;
      }
    }

    function splitChunkLines(content) {
      if (!content) return [];
      const trimmedEnd = content.endsWith('\n') ? content.slice(0, -1) : content;
      return trimmedEnd.split('\n');
    }

    function buildNormLineSet(content) {
      const set = new Set();
      const lines = splitChunkLines(content);
      for (let i = 0; i < lines.length; i++) {
        const norm = lines[i].replace(/[\s\u3000]+/g, '');
        if (norm) set.add(norm);
      }
      return set;
    }

    function renderLinesHtml(side, content, startLine, otherNormSet, focusLine, kw) {
      const lines = splitChunkLines(content);
      if (lines.length === 0) {
        return `<div style="padding:20px;color:var(--muted);text-align:center;">（当前区间无文本内容）</div>`;
      }
      const diffCls = side === 'left' ? 'is-diff-keep' : 'is-diff';
      const showDiff = cmpState.highlightDiff;
      const parts = new Array(lines.length);
      for (let i = 0; i < lines.length; i++) {
        const lnNo = startLine + i;
        const txt = lines[i];
        const norm = showDiff ? txt.replace(/[\s\u3000]+/g, '') : '';
        const isDiff = showDiff && norm.length > 0 && !otherNormSet.has(norm);
        const isFocus = focusLine !== null && lnNo === focusLine;
        const cls = `txt-line${isDiff ? ' ' + diffCls : ''}${isFocus ? ' is-focus-line' : ''}`;
        const idAttr = isFocus ? ` id="cmpFocus_${side}"` : '';
        parts[i] = `<div class="${cls}"${idAttr}><span class="txt-ln">${lnNo}</span><span class="txt-tx">${highlightEscapedLine(txt, kw)}</span></div>`;
      }
      return parts.join('');
    }

    async function compareFromBtn(btn) {
      const left = btn.getAttribute('data-keep');
      const right = btn.getAttribute('data-cur');
      await openFullTxtCompare(left, right);
    }

    async function openFullTxtCompare(left, right) {
      cmpState.leftRel = left;
      cmpState.rightRel = right;
      cmpState.markers = null;
      cmpState.focusLeftLine = null;
      cmpState.focusRightLine = null;
      cmpState.searchQuery = '';
      cmpState.nextSearchFrom = 0;

      const modal = document.getElementById('compareModal');
      const body = document.getElementById('compareBody');
      const standBtn = document.getElementById('btnCmpStandaloneTab');
      const standParams = new URLSearchParams({ left, right });
      standBtn.href = `/compare?${standParams.toString()}`;
      standBtn.style.display = document.body.classList.contains('standalone-compare') ? 'none' : 'inline-flex';
      document.getElementById('cmpDiffSummaryBadge').textContent = '正在读取完整 TXT…';

      modal.classList.add('open');
      body.innerHTML = `<div style="padding:36px;text-align:center;color:var(--muted);">正在直接打开双栏 TXT 全文并定位差异…</div>`;

      await loadFullCompareWindow({ leftOffset: 0, rightOffset: 0, includeMarkers: true, append: false });
    }

    async function loadFullCompareWindow(opts = {}) {
      const leftOffset = opts.leftOffset ?? 0;
      const rightOffset = opts.rightOffset ?? leftOffset;
      const includeMarkers = Boolean(opts.includeMarkers);
      const append = Boolean(opts.append);
      const searchKw = opts.searchQuery ?? '';
      const searchFrom = opts.searchFrom ?? 0;

      if (append) {
        if (cmpState.loadingMore) return;
        cmpState.loadingMore = true;
      }

      try {
        const q = new URLSearchParams({
          left: cmpState.leftRel,
          right: cmpState.rightRel,
          left_offset: String(leftOffset),
          right_offset: String(rightOffset),
          limit: '120000',
          clean: cmpState.clean ? '1' : '0',
          markers: includeMarkers ? '1' : '0',
        });
        if (searchKw) {
          q.set('q', searchKw);
          q.set('search_from', String(searchFrom));
        }

        const res = await fetch(`/api/compare/full?${q.toString()}`);
        const data = await res.json();
        if (!res.ok) {
          document.getElementById('compareBody').innerHTML =
            `<div style="padding:28px;color:#fca5a5;">${escapeHtml(data.error || '打开 TXT 失败')}</div>`;
          return;
        }

        if (data.markers) {
          cmpState.markers = data.markers;
        }
        if (data.search_hit) {
          if (data.search_hit.found) {
            cmpState.searchQuery = data.search_hit.query;
            cmpState.nextSearchFrom = data.search_hit.next_search_from || 0;
            cmpState.focusLeftLine = data.search_hit.left_match_line;
            cmpState.focusRightLine = data.search_hit.right_match_line;
          } else {
            showToast(`未在全文中找到“${data.search_hit.query}”`);
            return;
          }
        }

        if (append && cmpState.left && cmpState.right) {
          const leftOtherSet = buildNormLineSet(cmpState.right.content + data.right.content);
          const rightOtherSet = buildNormLineSet(cmpState.left.content + data.left.content);

          if (data.left.content && data.left.offset >= cmpState.left.end_offset) {
            const lBox = document.getElementById('cmpLinesLeft');
            if (lBox) {
              lBox.insertAdjacentHTML(
                'beforeend',
                renderLinesHtml('left', data.left.content, data.left.start_line, leftOtherSet, null, cmpState.searchQuery)
              );
            }
            cmpState.left.content += data.left.content;
            cmpState.left.end_offset = data.left.end_offset;
            cmpState.left.end_line = data.left.end_line;
            cmpState.left.has_more = data.left.has_more;
          }
          if (data.right.content && data.right.offset >= cmpState.right.end_offset) {
            const rBox = document.getElementById('cmpLinesRight');
            if (rBox) {
              rBox.insertAdjacentHTML(
                'beforeend',
                renderLinesHtml('right', data.right.content, data.right.start_line, rightOtherSet, null, cmpState.searchQuery)
              );
            }
            cmpState.right.content += data.right.content;
            cmpState.right.end_offset = data.right.end_offset;
            cmpState.right.end_line = data.right.end_line;
            cmpState.right.has_more = data.right.has_more;
          }
          updateCompareRangeLabels();
        } else {
          cmpState.left = data.left;
          cmpState.right = data.right;
          renderFullCompareShell();
        }
      } catch (e) {
        if (!append) {
          document.getElementById('compareBody').innerHTML =
            `<div style="padding:28px;color:#fca5a5;">打开 TXT 失败: ${escapeHtml(e.message)}</div>`;
        }
      } finally {
        cmpState.loadingMore = false;
      }
    }

    function renderFullCompareShell() {
      const L = cmpState.left, R = cmpState.right;
      const M = cmpState.markers || {};
      const badgeEl = document.getElementById('cmpDiffSummaryBadge');
      if (M.identical_raw) {
        badgeEl.className = 'badge badge-keep';
        badgeEl.textContent = '两份 TXT 原始文本 100% 完全一致';
      } else if (M.first_diff && M.first_diff.label) {
        badgeEl.className = M.first_diff.kind === 'content_diff' ? 'badge badge-similar' : 'badge badge-exact';
        badgeEl.textContent = M.first_diff.label;
      } else {
        badgeEl.className = 'badge badge-exact';
        badgeEl.textContent = '双栏 TXT 全文就绪';
      }

      if (document.body.classList.contains('standalone-compare')) {
        document.title = `TXT对比: ${L.filename} vs ${R.filename}`;
      }

      const chapters = M.chapters || [];
      const chapOptions = chapters.length > 0
        ? `<option value="">📑 跳转章节（共 ${chapters.length} 处）…</option>` +
          chapters.map((c, idx) => `<option value="${idx}">${escapeHtml(c.title)}</option>`).join('')
        : `<option value="">（未检出标准章节标题）</option>`;

      const diffBtnHtml = (!M.identical_raw && M.first_diff)
        ? `<button class="btn" style="padding:4px 9px;font-size:12px;border-color:#f59e0b;color:#fcd34d;" onclick="jumpToFirstDiff()">⚡ 跳至首处差异</button>`
        : '';
      const shorterBtnHtml = M.shorter_end
        ? `<button class="btn" style="padding:4px 9px;font-size:12px;border-color:#38bdf8;color:#7dd3fc;" onclick="jumpToShorterEnd()" title="${escapeHtml(M.shorter_end.label)}">📌 跳至短版末尾</button>`
        : '';

      const leftRawUrl = `/api/file/raw?path=${encodeURIComponent(L.rel_path)}`;
      const rightRawUrl = `/api/file/raw?path=${encodeURIComponent(R.rel_path)}`;

      const leftOtherSet = buildNormLineSet(R.content);
      const rightOtherSet = buildNormLineSet(L.content);
      const leftLinesHtml = renderLinesHtml('left', L.content, L.start_line, leftOtherSet, cmpState.focusLeftLine, cmpState.searchQuery);
      const rightLinesHtml = renderLinesHtml('right', R.content, R.start_line, rightOtherSet, cmpState.focusRightLine, cmpState.searchQuery);

      const body = document.getElementById('compareBody');
      body.innerHTML = `
        <div class="cmp-toolbar">
          <div class="cmp-tool-group">
            ${diffBtnHtml}
            ${shorterBtnHtml}
            <select class="cmp-select" id="selCmpChapter" onchange="onJumpChapter(this.value)" ${chapters.length === 0 ? 'disabled' : ''}>
              ${chapOptions}
            </select>
            <button class="btn" style="padding:4px 8px;font-size:12px;" onclick="jumpComparePct(0)">开头</button>
            <button class="btn" style="padding:4px 8px;font-size:12px;" onclick="jumpComparePct(0.25)">25%</button>
            <button class="btn" style="padding:4px 8px;font-size:12px;" onclick="jumpComparePct(0.5)">50%</button>
            <button class="btn" style="padding:4px 8px;font-size:12px;" onclick="jumpComparePct(0.75)">75%</button>
            <button class="btn" style="padding:4px 8px;font-size:12px;" onclick="jumpComparePct(1)">末尾</button>
          </div>
          <div class="cmp-tool-group">
            <input type="text" class="cmp-search-inp" id="inpCmpSearch" value="${escapeHtml(cmpState.searchQuery)}" placeholder="全文搜索词（回车下一处）" onkeydown="if(event.key==='Enter')searchInFullCompare()" />
            <button class="btn" style="padding:4px 9px;font-size:12px;" onclick="searchInFullCompare()">🔍 查找</button>
            <label style="display:inline-flex;align-items:center;gap:4px;cursor:pointer;">
              <input type="checkbox" id="chkCmpSyncScroll" ${cmpState.syncScroll ? 'checked' : ''} onchange="cmpState.syncScroll=this.checked" />
              同步滚动
            </label>
            <label style="display:inline-flex;align-items:center;gap:4px;cursor:pointer;">
              <input type="checkbox" id="chkCmpHighlight" ${cmpState.highlightDiff ? 'checked' : ''} onchange="toggleCmpHighlight(this.checked)" />
              高亮差异行
            </label>
            <label style="display:inline-flex;align-items:center;gap:4px;cursor:pointer;" title="默认展示 100% 原始 TXT 文本；勾选后剥离 Discuz! 编辑/审核等版务行">
              <input type="checkbox" id="chkCmpClean" ${cmpState.clean ? 'checked' : ''} onchange="toggleCmpClean(this.checked)" />
              剥离版务行
            </label>
          </div>
        </div>
        <div class="cmp-cols-full">
          <div class="cmp-pane-full">
            <div class="cmp-pane-head">
              <div style="min-width:0;flex:1;">
                <div><span class="badge badge-keep">★ 推荐保留基准</span> <strong>${escapeHtml(L.filename)}</strong></div>
                <div class="file-path">${escapeHtml(L.rel_path)}</div>
                <div class="file-metrics" style="margin-top:4px;gap:10px;">
                  <span>有效字数: <strong>${L.effective_chars.toLocaleString()}</strong></span>
                  <span>总行数: ${L.total_lines.toLocaleString()}</span>
                  <span>大小: ${formatBytes(L.size_bytes)}</span>
                  <span>编码: ${escapeHtml(L.encoding)}</span>
                  <span id="cmpRangeLeft" style="color:#93c5fd;"></span>
                </div>
              </div>
              <div style="display:flex;gap:6px;flex-wrap:wrap;">
                <a class="btn" style="padding:4px 8px;font-size:12px;text-decoration:none;" href="${leftRawUrl}" target="_blank" rel="noopener">📄 直开完整TXT</a>
                <a class="btn" style="padding:4px 8px;font-size:12px;text-decoration:none;" href="${leftRawUrl}&download=1">⬇ 下载</a>
              </div>
            </div>
            <div class="cmp-pane-scroll" id="cmpScrollLeft" onscroll="onComparePaneScroll('left')">
              <div id="cmpPrevNavLeft" class="cmp-chunk-nav" style="display:none;">
                <button class="btn" style="font-size:12px;padding:4px 12px;" onclick="jumpComparePct(0)">⏫ 回到全文开头 (第 1 行)</button>
              </div>
              <div id="cmpLinesLeft">${leftLinesHtml}</div>
              <div id="cmpMoreNavLeft" class="cmp-chunk-nav" style="display:none;">
                <button class="btn" style="font-size:12px;padding:5px 14px;" onclick="loadNextCompareChunk()">⏬ 继续向下加载后续正文…</button>
              </div>
            </div>
          </div>
          <div class="cmp-pane-full">
            <div class="cmp-pane-head">
              <div style="min-width:0;flex:1;">
                <div><span class="badge badge-similar">待对比重复项</span> <strong>${escapeHtml(R.filename)}</strong></div>
                <div class="file-path">${escapeHtml(R.rel_path)}</div>
                <div class="file-metrics" style="margin-top:4px;gap:10px;">
                  <span>有效字数: <strong>${R.effective_chars.toLocaleString()}</strong></span>
                  <span>总行数: ${R.total_lines.toLocaleString()}</span>
                  <span>大小: ${formatBytes(R.size_bytes)}</span>
                  <span>编码: ${escapeHtml(R.encoding)}</span>
                  <span id="cmpRangeRight" style="color:#93c5fd;"></span>
                </div>
              </div>
              <div style="display:flex;gap:6px;flex-wrap:wrap;">
                <a class="btn" style="padding:4px 8px;font-size:12px;text-decoration:none;" href="${rightRawUrl}" target="_blank" rel="noopener">📄 直开完整TXT</a>
                <a class="btn" style="padding:4px 8px;font-size:12px;text-decoration:none;" href="${rightRawUrl}&download=1">⬇ 下载</a>
              </div>
            </div>
            <div class="cmp-pane-scroll" id="cmpScrollRight" onscroll="onComparePaneScroll('right')">
              <div id="cmpPrevNavRight" class="cmp-chunk-nav" style="display:none;">
                <button class="btn" style="font-size:12px;padding:4px 12px;" onclick="jumpComparePct(0)">⏫ 回到全文开头 (第 1 行)</button>
              </div>
              <div id="cmpLinesRight">${rightLinesHtml}</div>
              <div id="cmpMoreNavRight" class="cmp-chunk-nav" style="display:none;">
                <button class="btn" style="font-size:12px;padding:5px 14px;" onclick="loadNextCompareChunk()">⏬ 继续向下加载后续正文…</button>
              </div>
            </div>
          </div>
        </div>`;

      updateCompareRangeLabels();

      requestAnimationFrame(() => {
        const fLeft = document.getElementById('cmpFocus_left');
        const fRight = document.getElementById('cmpFocus_right');
        syncingScrollSide = 'init';
        if (fLeft) fLeft.scrollIntoView({ block: 'center' });
        if (fRight) fRight.scrollIntoView({ block: 'center' });
        requestAnimationFrame(() => { syncingScrollSide = null; });
      });
    }

    function updateCompareRangeLabels() {
      const L = cmpState.left, R = cmpState.right;
      if (!L || !R) return;
      const lEl = document.getElementById('cmpRangeLeft');
      const rEl = document.getElementById('cmpRangeRight');
      if (lEl) {
        const pct = L.total_chars > 0 ? Math.round((L.end_offset / L.total_chars) * 100) : 100;
        lEl.textContent = `当前显示: 第 ${L.start_line.toLocaleString()}~${L.end_line.toLocaleString()} 行 (${pct}%)`;
      }
      if (rEl) {
        const pct = R.total_chars > 0 ? Math.round((R.end_offset / R.total_chars) * 100) : 100;
        rEl.textContent = `当前显示: 第 ${R.start_line.toLocaleString()}~${R.end_line.toLocaleString()} 行 (${pct}%)`;
      }
      const prevL = document.getElementById('cmpPrevNavLeft');
      const prevR = document.getElementById('cmpPrevNavRight');
      const moreL = document.getElementById('cmpMoreNavLeft');
      const moreR = document.getElementById('cmpMoreNavRight');
      if (prevL) prevL.style.display = L.has_prev ? 'block' : 'none';
      if (prevR) prevR.style.display = R.has_prev ? 'block' : 'none';
      if (moreL) moreL.style.display = L.has_more ? 'block' : 'none';
      if (moreR) moreR.style.display = R.has_more ? 'block' : 'none';
    }

    function onComparePaneScroll(side) {
      const src = document.getElementById(side === 'left' ? 'cmpScrollLeft' : 'cmpScrollRight');
      if (!src) return;
      const sideObj = side === 'left' ? cmpState.left : cmpState.right;
      if (sideObj && sideObj.has_more && !cmpState.loadingMore) {
        if (src.scrollHeight - src.scrollTop - src.clientHeight < 260) {
          loadNextCompareChunk();
        }
      }
      if (!cmpState.syncScroll) return;
      if (syncingScrollSide && syncingScrollSide !== side) return;
      const dst = document.getElementById(side === 'left' ? 'cmpScrollRight' : 'cmpScrollLeft');
      if (!dst) return;
      syncingScrollSide = side;
      const maxSrc = Math.max(1, src.scrollHeight - src.clientHeight);
      const maxDst = Math.max(0, dst.scrollHeight - dst.clientHeight);
      if (Math.abs(src.scrollHeight - dst.scrollHeight) < 420) {
        dst.scrollTop = Math.min(maxDst, src.scrollTop);
      } else {
        dst.scrollTop = (src.scrollTop / maxSrc) * maxDst;
      }
      requestAnimationFrame(() => { syncingScrollSide = null; });
    }

    async function loadNextCompareChunk() {
      if (!cmpState.left || !cmpState.right || cmpState.loadingMore) return;
      if (!cmpState.left.has_more && !cmpState.right.has_more) return;
      await loadFullCompareWindow({
        leftOffset: cmpState.left.end_offset,
        rightOffset: cmpState.right.end_offset,
        includeMarkers: false,
        append: true,
      });
    }

    async function jumpToFirstDiff() {
      const fd = cmpState.markers && cmpState.markers.first_diff;
      if (!fd) return;
      cmpState.focusLeftLine = fd.left_line || null;
      cmpState.focusRightLine = fd.right_line || null;
      await loadFullCompareWindow({
        leftOffset: fd.left_offset || 0,
        rightOffset: fd.right_offset || 0,
        includeMarkers: false,
        append: false,
      });
    }

    async function jumpToShorterEnd() {
      const se = cmpState.markers && cmpState.markers.shorter_end;
      if (!se) return;
      const fd = cmpState.markers && cmpState.markers.first_diff;
      cmpState.focusLeftLine = (fd && fd.kind === 'shorter_cutoff') ? fd.left_line : null;
      cmpState.focusRightLine = (fd && fd.kind === 'shorter_cutoff') ? fd.right_line : null;
      await loadFullCompareWindow({
        leftOffset: se.left_offset || 0,
        rightOffset: se.right_offset || 0,
        includeMarkers: false,
        append: false,
      });
    }

    async function onJumpChapter(idxStr) {
      if (idxStr === '') return;
      const chaps = (cmpState.markers && cmpState.markers.chapters) || [];
      const ch = chaps[Number(idxStr)];
      if (!ch) return;
      cmpState.focusLeftLine = null;
      cmpState.focusRightLine = null;
      await loadFullCompareWindow({
        leftOffset: ch.left_offset || 0,
        rightOffset: ch.right_offset || 0,
        includeMarkers: false,
        append: false,
      });
    }

    async function jumpComparePct(pct) {
      if (!cmpState.left || !cmpState.right) return;
      cmpState.focusLeftLine = null;
      cmpState.focusRightLine = null;
      const lTotal = cmpState.left.total_chars || 0;
      const rTotal = cmpState.right.total_chars || 0;
      const lTarget = pct >= 1 ? Math.max(0, lTotal - 40000) : Math.floor(lTotal * pct);
      const rTarget = pct >= 1 ? Math.max(0, rTotal - 40000) : Math.floor(rTotal * pct);
      await loadFullCompareWindow({
        leftOffset: lTarget,
        rightOffset: rTarget,
        includeMarkers: false,
        append: false,
      });
      if (pct >= 1) {
        requestAnimationFrame(() => {
          const sL = document.getElementById('cmpScrollLeft');
          const sR = document.getElementById('cmpScrollRight');
          syncingScrollSide = 'init';
          if (sL) sL.scrollTop = sL.scrollHeight;
          if (sR) sR.scrollTop = sR.scrollHeight;
          requestAnimationFrame(() => { syncingScrollSide = null; });
        });
      }
    }

    async function searchInFullCompare() {
      const inp = document.getElementById('inpCmpSearch');
      const kw = (inp ? inp.value : '').trim();
      if (!kw) {
        cmpState.searchQuery = '';
        cmpState.nextSearchFrom = 0;
        renderFullCompareShell();
        return;
      }
      if (kw !== cmpState.searchQuery) {
        cmpState.nextSearchFrom = 0;
      }
      await loadFullCompareWindow({
        leftOffset: 0,
        rightOffset: 0,
        includeMarkers: false,
        append: false,
        searchQuery: kw,
        searchFrom: cmpState.nextSearchFrom,
      });
    }

    function toggleCmpHighlight(enabled) {
      cmpState.highlightDiff = Boolean(enabled);
      if (cmpState.left && cmpState.right) {
        const sL = document.getElementById('cmpScrollLeft')?.scrollTop || 0;
        const sR = document.getElementById('cmpScrollRight')?.scrollTop || 0;
        renderFullCompareShell();
        const nL = document.getElementById('cmpScrollLeft');
        const nR = document.getElementById('cmpScrollRight');
        if (nL) nL.scrollTop = sL;
        if (nR) nR.scrollTop = sR;
      }
    }

    async function toggleCmpClean(enabled) {
      cmpState.clean = Boolean(enabled);
      cmpState.focusLeftLine = null;
      cmpState.focusRightLine = null;
      await loadFullCompareWindow({
        leftOffset: cmpState.left ? cmpState.left.offset : 0,
        rightOffset: cmpState.right ? cmpState.right.offset : 0,
        includeMarkers: true,
        append: false,
      });
    }

    function closeCompareModal() {
      if (document.body.classList.contains('standalone-compare')) {
        window.close();
        window.location.href = '/';
        return;
      }
      document.getElementById('compareModal').classList.remove('open');
      cmpState.left = null;
      cmpState.right = null;
    }

    async function openLogsModal() {
      const modal = document.getElementById('logsModal');
      const body = document.getElementById('logsBody');
      modal.classList.add('open');
      body.innerHTML = '正在读取隔离回收目录日志…';

      const res = await fetch('/api/logs');
      const data = await res.json();
      const logs = data.logs || [];
      if (logs.length === 0) {
        body.innerHTML = '<div class="empty-state" style="margin:0;">暂无清理或还原记录。</div>';
        return;
      }

      const rows = logs.map(item => {
        const isMove = item.action === 'QUARANTINE_MOVE';
        const actionBadge = isMove
          ? '<span class="badge badge-similar">移入隔离区</span>'
          : '<span class="badge badge-keep">已还原</span>';
        const restoreBtn = item.can_restore
          ? `<button class="btn" style="padding:3px 9px;font-size:12px;" data-q="${escapeHtml(item.quarantine_rel_path)}" data-s="${escapeHtml(item.src_rel_path)}" onclick="restoreFromBtn(this)">↩ 还原至原位</button>`
          : '<span style="color:var(--muted);font-size:12px;">-</span>';
        return `
          <tr>
            <td style="white-space:nowrap;">${escapeHtml(item.timestamp)}</td>
            <td>${actionBadge}</td>
            <td><code>${escapeHtml(item.src_rel_path)}</code></td>
            <td><code>${escapeHtml(item.quarantine_rel_path)}</code></td>
            <td style="white-space:nowrap;">${formatBytes(item.size_bytes)}</td>
            <td style="white-space:nowrap;">${restoreBtn}</td>
          </tr>`;
      }).join('');

      body.innerHTML = `
        <table class="log-table">
          <thead>
            <tr><th>时间</th><th>动作</th><th>原相对路径</th><th>隔离区相对路径</th><th>大小</th><th>操作</th></tr>
          </thead>
          <tbody>${rows}</tbody>
        </table>`;
    }

    async function restoreFromBtn(btn) {
      const qPath = btn.getAttribute('data-q');
      const sPath = btn.getAttribute('data-s');
      btn.disabled = true;
      const res = await fetch('/api/restore', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ quarantine_rel_path: qPath, src_rel_path: sPath })
      });
      const data = await res.json();
      if (!res.ok) {
        showToast(data.error || '还原失败');
        btn.disabled = false;
        return;
      }
      showToast(`✅ 已还原文件至 ${sPath}`);
      await openLogsModal();
    }

    function closeLogsModal() {
      document.getElementById('logsModal').classList.remove('open');
    }

    async function openHistoryModal() {
      const modal = document.getElementById('historyModal');
      const body = document.getElementById('historyBody');
      modal.classList.add('open');
      body.innerHTML = '正在读取本地持久化的扫描运行与断点记录…';

      const res = await fetch('/api/scan/history');
      const data = await res.json();
      const items = data.history || [];
      if (items.length === 0) {
        body.innerHTML = '<div class="empty-state" style="margin:0;">暂无扫描历史记录。</div>';
        return;
      }

      const badgeMap = {
        'SCAN_STARTED': '<span class="badge badge-exact">全量扫描</span>',
        'SCAN_RESUMED': '<span class="badge badge-keep">断点续扫</span>',
        'STAGE_SNAPSHOT': '<span class="badge" style="background:rgba(148,163,184,0.18);color:#cbd5e1;">阶段快照</span>',
        'SCAN_COMPLETED': '<span class="badge badge-keep">扫描完成</span>',
        'SCAN_INTERRUPTED': '<span class="badge badge-similar">手动/信号中断</span>',
        'SCAN_ERROR_INTERRUPTED': '<span class="badge badge-warn">异常中断</span>',
        'STARTUP_RECOVERED_INTERRUPTED': '<span class="badge badge-similar">重启自动恢复</span>',
      };

      const rows = items.map(it => {
        const b = badgeMap[it.event] || `<span class="badge">${escapeHtml(it.event)}</span>`;
        const prog = `${(it.processed || 0).toLocaleString()}/${(it.total || 0).toLocaleString()} (${Number(it.progress_pct || 0).toFixed(1)}%)`;
        const detail = it.interrupt_reason
          ? `${escapeHtml(it.message)}<div style="color:#fcd34d;font-size:11.5px;margin-top:2px;">原因: ${escapeHtml(it.interrupt_reason)}</div>`
          : escapeHtml(it.message);
        return `
          <tr>
            <td style="white-space:nowrap;">${escapeHtml(it.timestamp)}</td>
            <td style="white-space:nowrap;">#${escapeHtml(it.scan_id)}</td>
            <td style="white-space:nowrap;">${b}</td>
            <td style="white-space:nowrap;">${escapeHtml(prog)}</td>
            <td style="white-space:nowrap;">${escapeHtml(it.elapsed_display || formatDuration(it.elapsed_sec))}</td>
            <td style="white-space:nowrap;">${escapeHtml(it.groups_count)} 组</td>
            <td>${detail}</td>
          </tr>`;
      }).join('');

      body.innerHTML = `
        <table class="log-table">
          <thead>
            <tr><th>时间</th><th>批次</th><th>事件类型</th><th>进度</th><th>耗时</th><th>保留组数</th><th>说明 / 断点诊断</th></tr>
          </thead>
          <tbody>${rows}</tbody>
        </table>`;
    }

    function closeHistoryModal() {
      document.getElementById('historyModal').classList.remove('open');
    }

    (async function init() {
      const urlParams = new URLSearchParams(window.location.search);
      if (window.location.pathname === '/compare' && urlParams.get('left') && urlParams.get('right')) {
        document.body.classList.add('standalone-compare');
        await openFullTxtCompare(urlParams.get('left'), urlParams.get('right'));
        return;
      }

      await loadConfig();
      const [stRes, clRes] = await Promise.all([
        fetch('/api/scan/status'),
        fetch('/api/cleanup/status')
      ]);
      const st = await stRes.json();
      const cst = await clRes.json();

      if (st.params) {
        if (st.params.containment_threshold) {
          document.getElementById('inpContain').value = Math.round(st.params.containment_threshold * 100);
        }
        if (st.params.similarity_threshold) {
          document.getElementById('inpSim').value = Math.round(st.params.similarity_threshold * 100);
        }
        if (st.params.min_effective_chars) {
          document.getElementById('inpMinChars').value = st.params.min_effective_chars;
        }
        if (st.params.enable_t2s !== undefined) {
          document.getElementById('chkEnableT2S').checked = Boolean(st.params.enable_t2s);
        }
      }

      renderStatus(st);
      if (cst && cst.state === 'running') {
        renderCleanupStatus(cst);
        beginCleanupPolling();
      } else if (cst && (cst.state === 'completed' || cst.state === 'error')) {
        renderCleanupStatus(cst);
      }

      if (st.state === 'running') {
        if ((st.snapshot_seq || 0) > 0) {
          lastLoadedScanKey = `${st.scan_id}:${st.state}:${st.snapshot_seq || 0}`;
          await fetchResults(true);
        }
        beginPolling();
      } else {
        await pollStatus();
      }
    })();
  </script>
</body>
</html>
"""


# ==================== 6. 轻量多线程 HTTP 服务路由 ====================


class DedupHTTPHandler(BaseHTTPRequestHandler):
    service: NovelDedupService

    def log_message(self, fmt: str, *args: Any) -> None:
        if (
            self.path.startswith("/api/scan/status")
            or self.path.startswith("/api/cleanup/status")
            or self.path.startswith("/api/health")
        ):
            return
        sys.stdout.write(
            f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {self.address_string()} {fmt % args}\n"
        )
        sys.stdout.flush()

    def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: str, status: int = HTTPStatus.OK) -> None:
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_txt_file(
        self,
        rel_path: str,
        download: bool = False,
        original_bytes: bool = False,
    ) -> None:
        full_path, _enc, utf8_payload = self.service.open_txt_file(
            rel_path, raw_bytes=(download or original_bytes)
        )
        disp_type = "attachment" if download else "inline"
        encoded_fname = quote(full_path.name)
        ascii_fallback = re.sub(r"[^\x20-\x7e]", "_", full_path.name).replace('"', "_")

        if utf8_payload is not None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(utf8_payload)))
            self.send_header(
                "Content-Disposition",
                f"{disp_type}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded_fname}",
            )
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(utf8_payload)
        else:
            file_size = full_path.stat().st_size
            self.send_response(HTTPStatus.OK)
            self.send_header(
                "Content-Type",
                "application/octet-stream" if download else "text/plain",
            )
            self.send_header("Content-Length", str(file_size))
            self.send_header(
                "Content-Disposition",
                f"{disp_type}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded_fname}",
            )
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            with full_path.open("rb") as fp:
                while True:
                    buf = fp.read(65536)
                    if not buf:
                        break
                    self.wfile.write(buf)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        if length > 25 * 1024 * 1024:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path

        try:
            if route in ("/", "/index.html", "/compare"):
                self._send_html(INDEX_HTML)
            elif route == "/api/file/raw":
                qs = parse_qs(parsed.query)
                rel_p = (qs.get("path") or [""])[0]
                if not rel_p:
                    self._send_json({"error": "缺少文件路径参数 path"}, HTTPStatus.BAD_REQUEST)
                    return
                dl = _parse_bool_flag((qs.get("download") or ["0"])[0], False)
                orig = _parse_bool_flag((qs.get("original") or ["0"])[0], False)
                self._send_txt_file(rel_p, download=dl, original_bytes=orig)
            elif route == "/api/compare/full":
                qs = parse_qs(parsed.query)
                left = (qs.get("left") or [""])[0]
                right = (qs.get("right") or [""])[0]
                if not left or not right:
                    self._send_json({"error": "缺少对比文件路径参数 left / right"}, HTTPStatus.BAD_REQUEST)
                    return
                base_off_str = (qs.get("left_offset") or qs.get("offset") or ["0"])[0]
                l_off = int(base_off_str or "0")
                raw_r_off = (qs.get("right_offset") or [""])[0].strip()
                r_off = int(raw_r_off) if raw_r_off != "" else None
                lim = int((qs.get("limit") or ["120000"])[0] or "120000")
                clean_flag = _parse_bool_flag((qs.get("clean") or ["0"])[0], False)
                markers_flag = _parse_bool_flag((qs.get("markers") or ["1"])[0], True)
                sq = (qs.get("q") or qs.get("search_query") or [""])[0]
                s_from = int((qs.get("search_from") or ["0"])[0] or "0")
                self._send_json(
                    self.service.get_full_txt_comparison(
                        left_rel=left,
                        right_rel=right,
                        left_offset=l_off,
                        right_offset=r_off,
                        limit=lim,
                        clean=clean_flag,
                        include_markers=markers_flag,
                        search_query=sq,
                        search_from=s_from,
                    )
                )
            elif route == "/api/health":
                # 借由容器周期性健康检查顺带触发超时空闲分组缓存回收（零额外后台轮询线程开销）
                self.service.maybe_evict_idle_cache(force=False)
                self._send_json(
                    {
                        "status": "ok",
                        "version": APP_VERSION,
                        "rss_mb": get_process_rss_mb(),
                        "groups_cached_in_ram": self.service.is_groups_cached_in_ram(),
                    }
                )
            elif route == "/api/config":
                self._send_json(
                    {
                        "version": APP_VERSION,
                        "scan_dir": str(self.service.scan_dir),
                        "quarantine_dir": str(self.service.quarantine_dir),
                        "state_dir": str(self.service.state_dir),
                        "default_containment": self.service.default_containment,
                        "default_similarity": self.service.default_similarity,
                        "default_min_chars": self.service.default_min_chars,
                        "default_enable_t2s": self.service.default_enable_t2s,
                        "idle_cache_ttl_sec": self.service.idle_cache_ttl_sec,
                        "rss_mb": get_process_rss_mb(),
                    }
                )
            elif route == "/api/scan/status":
                self._send_json(self.service.get_status())
            elif route == "/api/scan/results":
                # 支持可选查询参数（不传时完全保持向后兼容默认排序）：
                # ?sort_by=similarity|default|bytes|chars|count & order=desc|asc & group_type=all|exact|similar & min_similarity=0.8 & q=关键字
                qs = parse_qs(parsed.query)
                sort_by = (qs.get("sort_by") or ["default"])[0]
                order = (qs.get("order") or qs.get("sort_order") or ["desc"])[0]
                group_type = (qs.get("group_type") or ["all"])[0]
                query_kw = (qs.get("q") or qs.get("query") or [""])[0]
                raw_min_sim = (qs.get("min_similarity") or [""])[0].strip()
                min_sim: Optional[float] = None
                if raw_min_sim != "":
                    try:
                        min_sim = float(raw_min_sim)
                    except ValueError as exc:
                        raise ValueError(f"非法的 min_similarity 数值: {raw_min_sim}") from exc
                data = self.service.get_results(
                    sort_by=sort_by,
                    order=order,
                    group_type=group_type,
                    min_similarity=min_sim,
                    query=query_kw,
                )
                self._send_json(data)
            elif route == "/api/scan/history":
                self._send_json({"history": self.service.list_scan_history(limit=120)})
            elif route == "/api/cleanup/status":
                self._send_json(self.service.get_cleanup_status())
            elif route == "/api/compare":
                qs = parse_qs(parsed.query)
                left = (qs.get("left") or [""])[0]
                right = (qs.get("right") or [""])[0]
                if not left or not right:
                    self._send_json({"error": "缺少对比文件路径参数"}, HTTPStatus.BAD_REQUEST)
                    return
                self._send_json(self.service.get_file_comparison(left, right))
            elif route == "/api/logs":
                self._send_json({"logs": self.service.list_cleanup_logs(limit=200)})
            else:
                self._send_json({"error": "Not Found"}, HTTPStatus.NOT_FOUND)
        except FileNotFoundError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except Exception as exc:
            traceback.print_exc()
            self._send_json({"error": f"服务器内部错误: {exc}"}, HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path

        try:
            payload = self._read_json_body()
            if route == "/api/scan/start":
                ok, msg = self.service.start_scan_async(
                    containment_threshold=payload.get("containment_threshold"),
                    similarity_threshold=payload.get("similarity_threshold"),
                    min_effective_chars=payload.get("min_effective_chars"),
                    resume=bool(payload.get("resume", False)),
                    enable_t2s=payload.get("enable_t2s"),
                )
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.CONFLICT)
                    return
                self._send_json({"message": msg, "status": self.service.get_status()})
            elif route == "/api/scan/stop":
                reason = str(payload.get("reason") or "用户在 WebUI 手动停止扫描")
                ok, msg = self.service.request_stop(reason=reason)
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.CONFLICT)
                    return
                self._send_json({"message": msg, "status": self.service.get_status()})
            elif route == "/api/cleanup/start":
                rel_paths = payload.get("rel_paths")
                if not isinstance(rel_paths, list):
                    self._send_json({"error": "rel_paths 必须为路径数组"}, HTTPStatus.BAD_REQUEST)
                    return
                ok, msg = self.service.start_cleanup_async([str(p) for p in rel_paths])
                if not ok:
                    self._send_json({"error": msg}, HTTPStatus.CONFLICT)
                    return
                self._send_json(
                    {
                        "message": msg,
                        "cleanup_status": self.service.get_cleanup_status(),
                    }
                )
            elif route == "/api/cleanup":
                rel_paths = payload.get("rel_paths")
                if not isinstance(rel_paths, list):
                    self._send_json({"error": "rel_paths 必须为路径数组"}, HTTPStatus.BAD_REQUEST)
                    return
                result = self.service.quarantine_files([str(p) for p in rel_paths])
                self._send_json(result)
            elif route == "/api/cache/release":
                before_rss = get_process_rss_mb()
                evicted = self.service.maybe_evict_idle_cache(force=True)
                if not evicted:
                    release_idle_memory()
                after_rss = get_process_rss_mb()
                self._send_json(
                    {
                        "evicted": evicted,
                        "rss_before_mb": before_rss,
                        "rss_after_mb": after_rss,
                        "groups_cached_in_ram": self.service.is_groups_cached_in_ram(),
                    }
                )
            elif route == "/api/restore":
                q_rel = str(payload.get("quarantine_rel_path") or "")
                s_rel = str(payload.get("src_rel_path") or "")
                if not q_rel or not s_rel:
                    self._send_json({"error": "缺少隔离路径或原路径参数"}, HTTPStatus.BAD_REQUEST)
                    return
                rec = self.service.restore_quarantined_file(q_rel, s_rel)
                self._send_json({"restored": rec})
            else:
                self._send_json({"error": "Not Found"}, HTTPStatus.NOT_FOUND)
        except (ValueError, FileExistsError) as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except FileNotFoundError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
        except RuntimeError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.CONFLICT)
        except Exception as exc:
            traceback.print_exc()
            self._send_json({"error": f"服务器内部错误: {exc}"}, HTTPStatus.INTERNAL_SERVER_ERROR)


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def create_http_server(
    host: str, port: int, service: NovelDedupService
) -> ReusableThreadingHTTPServer:
    handler_cls = type(
        "BoundDedupHTTPHandler", (DedupHTTPHandler,), {"service": service}
    )
    return ReusableThreadingHTTPServer((host, port), handler_cls)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="NAS 轻量级 .txt 小说查重与安全隔离清理 Web 服务"
    )
    parser.add_argument(
        "--scan-dir",
        default=os.environ.get("SCAN_DIR", "/data/novels"),
        help="待扫描的小说根目录 (默认环境变量 SCAN_DIR 或 /data/novels)",
    )
    parser.add_argument(
        "--quarantine-dir",
        default=os.environ.get("QUARANTINE_DIR", "/data/quarantine"),
        help="安全隔离回收目录 (默认环境变量 QUARANTINE_DIR 或 /data/quarantine)",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("HOST", "0.0.0.0"),
        help="Web 监听地址 (默认 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080")),
        help="Web 监听端口 (默认 8080)",
    )
    parser.add_argument(
        "--containment-threshold",
        type=float,
        default=float(os.environ.get("DEFAULT_CONTAINMENT_THRESHOLD", "0.80")),
        help="默认新旧版包含度阈值 0.50~0.99 (默认 0.80)",
    )
    parser.add_argument(
        "--similarity-threshold",
        type=float,
        default=float(os.environ.get("DEFAULT_SIMILARITY_THRESHOLD", "0.75")),
        help="默认整体相似度阈值 0.50~0.99 (默认 0.75)",
    )
    parser.add_argument(
        "--min-chars",
        type=int,
        default=int(os.environ.get("DEFAULT_MIN_CHARS", "80")),
        help="参与高相似/包含匹配的最小有效字数 (默认 80)",
    )
    parser.add_argument(
        "--max-file-mb",
        type=int,
        default=int(os.environ.get("MAX_FILE_SIZE_MB", str(DEFAULT_MAX_FILE_MB))),
        help=f"单文件最大扫描体积上限 MB，超出将安全跳过防爆内存 (默认 {DEFAULT_MAX_FILE_MB})",
    )
    parser.add_argument(
        "--state-dir",
        default=os.environ.get("STATE_DIR", ""),
        help="扫描状态与断点指纹库持久化目录 (默认存放在 QUARANTINE_DIR/.dedup_state 下)",
    )
    parser.add_argument(
        "--idle-cache-ttl",
        type=int,
        default=int(os.environ.get("IDLE_CACHE_TTL_SEC", str(DEFAULT_IDLE_CACHE_TTL_SEC))),
        help=f"无任务空闲达到该秒数后自动卸载内存分组快照归还物理内存，0 为不自动卸载 (默认 {DEFAULT_IDLE_CACHE_TTL_SEC})",
    )
    parser.add_argument(
        "--enable-t2s",
        dest="enable_t2s",
        action="store_true",
        default=DEFAULT_ENABLE_T2S,
        help="开启离线简繁通配归一化查重 (默认开启，也可由环境变量 ENABLE_TRAD_TO_SIMP=0/1 控制)",
    )
    parser.add_argument(
        "--disable-t2s",
        dest="enable_t2s",
        action="store_false",
        help="关闭离线简繁通配归一化查重，将简繁体视作不同字符集比对",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    scan_dir = Path(args.scan_dir)
    quarantine_dir = Path(args.quarantine_dir)
    state_dir = Path(args.state_dir) if args.state_dir else None

    scan_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)

    if scan_dir.resolve() == quarantine_dir.resolve():
        sys.stderr.write("错误：扫描目录 (SCAN_DIR) 与隔离回收目录 (QUARANTINE_DIR) 不能为同一目录！\n")
        sys.exit(1)

    service = NovelDedupService(
        scan_dir=scan_dir,
        quarantine_dir=quarantine_dir,
        default_containment=args.containment_threshold,
        default_similarity=args.similarity_threshold,
        default_min_chars=args.min_chars,
        max_file_mb=args.max_file_mb,
        state_dir=state_dir,
        idle_cache_ttl_sec=args.idle_cache_ttl,
        default_enable_t2s=args.enable_t2s,
    )

    server = create_http_server(args.host, args.port, service)

    def _shutdown_handler(signum: int, _frame: Any) -> None:
        sys.stdout.write(f"\n收到退出信号 ({signum})，正在批量落盘断点与状态并关闭 Web 服务…\n")
        sys.stdout.flush()
        service.request_stop(reason=f"容器或服务收到停止信号 (signal={signum})")
        deadline = time.monotonic() + 2.5
        while service.get_status().get("state") == "running" and time.monotonic() < deadline:
            time.sleep(0.03)
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown_handler)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _shutdown_handler)

    sys.stdout.write(
        f"============================================================\n"
        f" NAS TXT 小说查重与安全清理服务 v{APP_VERSION} 已启动\n"
        f" 监听地址     : http://{args.host}:{args.port}\n"
        f" 待扫描目录   : {service.scan_dir}\n"
        f" 隔离回收目录 : {service.quarantine_dir}\n"
        f" 状态与断点库 : {service.state_dir}\n"
        f" 离线简繁通配 : {'默认开启' if service.default_enable_t2s else '默认关闭'}\n"
        f"============================================================\n"
    )
    sys.stdout.flush()

    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
