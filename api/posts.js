// Vercel Serverless Function: ○○のウワサ 投稿API
// GET  /api/posts?limit=50&idol=名前        → みんなのウワサ一覧（新着順）
// POST /api/posts { action:"post", idol, word, muhufu, custom, category, text, producer } → 投稿
// POST /api/posts { action:"like", id }     → いいね（同一IPは1投稿1回まで）
//
// DBは Upstash Redis（Vercel Marketplace連携）。連携すると環境変数
// KV_REST_API_URL / KV_REST_API_TOKEN が自動で入る（UPSTASH_REDIS_REST_* も可）。
// 環境変数が未設定の間は { enabled: false } を返し、投稿機能だけ静かに無効化される
// （抽選・カード画像生成はフロントだけで動く）。
// npm依存なし（Redis REST APIをfetchで叩く）。
//
// 安全対策:
// - アイドル名は190人の実在チェック。ワードは900語（通常840＋🩷60）に含まれる場合は
//   ジャンル・🩷フラグを照合し、含まれない場合はオリジナルワード（1〜20字）として受け付ける
// - 🩷ワード（および大人向けの語を含むオリジナルワード）は成人アイドル（公式18歳以上）としか
//   組み合わせられない（サーバー側でも検証）。露骨な性的単語・NGワード・URLはワードでも拒否
// - 本文90字・プロデューサー名20字まで、基本的なNGワード・URL投稿を弾く
// - IPは生で保存せず、レート制限・連投抑制・いいね重複防止用にハッシュ化して使う
// - アイコン画像は受け付けない（ブラウザ内処理のみ。投稿データに含めない）

const crypto = require("crypto");

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || "";
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const ENABLED = Boolean(REDIS_URL && REDIS_TOKEN);

const MAX_TEXT = 90;
const MAX_WORD = 20; // オリジナルワードの上限
const MAX_PRODUCER = 20;
const MAX_POSTS_STORED = 1000; // 保存上限（古いものから消える）
const GET_LIMIT_MAX = 100;
const GET_SCAN_MAX = 500; // 絞り込み時に走査する最大件数
const RATE_LIMIT_PER_MIN = 5; // 同一IPからの投稿は1分に5回まで
const DEDUPE_TTL_SEC = 10 * 60; // 同一内容の連投は10分間弾く
const LIKE_DEDUPE_TTL_SEC = 24 * 60 * 60;

// ===== ここから自動生成（scripts/build-data.js が data-src から注入） =====
// __GENERATED_DATA_START__
const IDOLS = {"相川千夏":{"type":"cool","adult":true},"愛野渚":{"type":"passion","adult":true},"相原雪乃":{"type":"cute","adult":true},"相葉夕美":{"type":"passion","adult":true},"赤城みりあ":{"type":"passion","adult":false},"赤西瑛梨華":{"type":"cute","adult":false},"浅野風香":{"type":"cute","adult":false},"浅利七海":{"type":"cool","adult":false},"アナスタシア":{"type":"cool","adult":false},"安部菜々":{"type":"cute","adult":false},"綾瀬穂乃香":{"type":"cool","adult":false},"荒木比奈":{"type":"cool","adult":true},"有浦柑奈":{"type":"cute","adult":true},"安斎都":{"type":"cute","adult":false},"五十嵐響子":{"type":"cute","adult":false},"池袋晶葉":{"type":"cute","adult":false},"伊集院惠":{"type":"cool","adult":true},"一ノ瀬志希":{"type":"cute","adult":true},"市原仁奈":{"type":"passion","adult":false},"イヴ・サンタクロース":{"type":"passion","adult":true},"今井加奈":{"type":"cute","adult":false},"井村雪菜":{"type":"cute","adult":false},"上田鈴帆":{"type":"passion","adult":false},"氏家むつみ":{"type":"cool","adult":false},"梅木音葉":{"type":"cool","adult":true},"江上椿":{"type":"cute","adult":true},"衛藤美紗希":{"type":"passion","adult":true},"海老原菜帆":{"type":"passion","adult":false},"及川雫":{"type":"passion","adult":false},"大石泉":{"type":"cool","adult":false},"太田優":{"type":"cute","adult":true},"大槻唯":{"type":"passion","adult":false},"大西由里子":{"type":"cute","adult":true},"大沼くるみ":{"type":"cute","adult":false},"大原みちる":{"type":"cute","adult":false},"岡崎泰葉":{"type":"cool","adult":false},"緒方智絵里":{"type":"cute","adult":false},"奥山沙織":{"type":"cute","adult":true},"乙倉悠貴":{"type":"cute","adult":false},"片桐早苗":{"type":"passion","adult":true},"上条春菜":{"type":"cool","adult":true},"神谷奈緒":{"type":"cool","adult":false},"川島瑞樹":{"type":"cool","adult":true},"神崎蘭子":{"type":"cool","adult":false},"岸部彩華":{"type":"cool","adult":true},"喜多日菜子":{"type":"passion","adult":false},"北川真尋":{"type":"passion","adult":false},"喜多見柚":{"type":"passion","adult":false},"木場真奈美":{"type":"cool","adult":true},"木村夏樹":{"type":"passion","adult":true},"キャシー・グラハム":{"type":"passion","adult":false},"桐野アヤ":{"type":"cool","adult":true},"桐生つかさ":{"type":"cool","adult":true},"日下部若葉":{"type":"cute","adult":true},"工藤忍":{"type":"cute","adult":false},"クラリス":{"type":"cute","adult":true},"栗原ネネ":{"type":"cute","adult":false},"黒川千秋":{"type":"cool","adult":true},"黒埼ちとせ":{"type":"cute","adult":true},"ケイト":{"type":"cool","adult":true},"古賀小春":{"type":"cute","adult":false},"輿水幸子":{"type":"cute","adult":false},"小関麗奈":{"type":"passion","adult":false},"小早川紗枝":{"type":"cute","adult":false},"小日向美穂":{"type":"cute","adult":false},"小松伊吹":{"type":"passion","adult":true},"小室千奈美":{"type":"cool","adult":true},"西園寺琴歌":{"type":"cute","adult":false},"財前時子":{"type":"passion","adult":true},"斉藤洋子":{"type":"passion","adult":true},"冴島清美":{"type":"passion","adult":false},"榊原里美":{"type":"cute","adult":false},"鷺沢文香":{"type":"cool","adult":true},"佐久間まゆ":{"type":"cute","adult":false},"櫻井桃華":{"type":"cute","adult":false},"佐々木千枝":{"type":"cool","adult":false},"佐城雪美":{"type":"cool","adult":false},"佐藤心":{"type":"passion","adult":true},"沢田麻理菜":{"type":"passion","adult":true},"椎名法子":{"type":"cute","adult":false},"塩見周子":{"type":"cool","adult":true},"篠原礼":{"type":"cool","adult":true},"渋谷凛":{"type":"cool","adult":false},"島村卯月":{"type":"cute","adult":false},"首藤葵":{"type":"passion","adult":false},"白菊ほたる":{"type":"cute","adult":false},"白坂小梅":{"type":"cool","adult":false},"白雪千夜":{"type":"cute","adult":false},"城ヶ崎美嘉":{"type":"passion","adult":false},"城ヶ崎莉嘉":{"type":"passion","adult":false},"杉坂海":{"type":"passion","adult":true},"涼宮星花":{"type":"cute","adult":true},"砂塚あきら":{"type":"cool","adult":false},"関裕美":{"type":"cute","adult":false},"瀬名詩織":{"type":"cool","adult":true},"仙崎恵磨":{"type":"passion","adult":true},"相馬夏美":{"type":"passion","adult":true},"高垣楓":{"type":"cool","adult":true},"高橋礼子":{"type":"cool","adult":true},"鷹富士茄子":{"type":"cool","adult":true},"高峯のあ":{"type":"cool","adult":true},"高森藍子":{"type":"passion","adult":false},"多田李衣菜":{"type":"cool","adult":false},"橘ありす":{"type":"cool","adult":false},"月宮雅":{"type":"cute","adult":true},"辻野あかり":{"type":"cute","adult":false},"土屋亜子":{"type":"passion","adult":false},"東郷あい":{"type":"cool","adult":true},"十時愛梨":{"type":"passion","adult":true},"道明寺歌鈴":{"type":"cute","adult":false},"長富蓮実":{"type":"cute","adult":false},"中野有香":{"type":"cute","adult":true},"ナターリア":{"type":"passion","adult":false},"並木芽衣子":{"type":"passion","adult":true},"成宮由愛":{"type":"cool","adult":false},"南条光":{"type":"passion","adult":false},"難波笑美":{"type":"passion","adult":false},"西川保奈美":{"type":"cool","adult":false},"西島櫂":{"type":"passion","adult":true},"新田美波":{"type":"cool","adult":true},"二宮飛鳥":{"type":"cool","adult":false},"丹羽仁美":{"type":"cute","adult":true},"野々村そら":{"type":"passion","adult":false},"服部瞳子":{"type":"cool","adult":true},"浜川愛結奈":{"type":"passion","adult":true},"浜口あやめ":{"type":"passion","adult":false},"早坂美玲":{"type":"cute","adult":false},"速水奏":{"type":"cool","adult":false},"原田美世":{"type":"cute","adult":true},"柊志乃":{"type":"cool","adult":true},"久川凪":{"type":"passion","adult":false},"久川颯":{"type":"cool","adult":false},"日野茜":{"type":"passion","adult":false},"姫川友紀":{"type":"passion","adult":true},"兵藤レナ":{"type":"cute","adult":true},"福山舞":{"type":"cute","adult":false},"藤居朋":{"type":"cool","adult":true},"藤本里奈":{"type":"cute","adult":true},"藤原肇":{"type":"cool","adult":false},"双葉杏":{"type":"cute","adult":false},"古澤頼子":{"type":"cool","adult":false},"ヘレン":{"type":"cool","adult":true},"北条加蓮":{"type":"cool","adult":false},"星輝子":{"type":"passion","adult":false},"堀裕子":{"type":"passion","adult":false},"本田未央":{"type":"passion","adult":false},"前川みく":{"type":"cute","adult":false},"槙原志保":{"type":"passion","adult":true},"松尾千鶴":{"type":"cool","adult":false},"松永涼":{"type":"cool","adult":true},"松原早耶":{"type":"cute","adult":true},"松本沙理奈":{"type":"cool","adult":true},"松山久美子":{"type":"passion","adult":true},"的場梨沙":{"type":"passion","adult":false},"間中美里":{"type":"cute","adult":true},"真鍋いつき":{"type":"passion","adult":true},"水木聖來":{"type":"cool","adult":true},"水野翠":{"type":"cool","adult":true},"水本ゆかり":{"type":"cute","adult":false},"三船美優":{"type":"cool","adult":true},"三村かな子":{"type":"cute","adult":false},"宮本フレデリカ":{"type":"cute","adult":true},"三好紗南":{"type":"passion","adult":false},"向井拓海":{"type":"passion","adult":true},"棟方愛海":{"type":"cute","adult":false},"村上巴":{"type":"passion","adult":false},"村松さくら":{"type":"cute","adult":false},"メアリー・コクラン":{"type":"passion","adult":false},"望月聖":{"type":"cool","adult":false},"持田亜里沙":{"type":"cute","adult":true},"桃井あずき":{"type":"cute","adult":false},"森久保乃々":{"type":"cool","adult":false},"諸星きらり":{"type":"passion","adult":false},"楊菲菲":{"type":"cute","adult":false},"八神マキノ":{"type":"cool","adult":true},"矢口美羽":{"type":"passion","adult":false},"柳清良":{"type":"cute","adult":true},"柳瀬美由紀":{"type":"cute","adult":false},"大和亜季":{"type":"cool","adult":true},"結城晴":{"type":"cool","adult":false},"遊佐こずえ":{"type":"cute","adult":false},"夢見りあむ":{"type":"passion","adult":true},"横山千佳":{"type":"cute","adult":false},"吉岡沙紀":{"type":"cool","adult":false},"依田芳乃":{"type":"passion","adult":false},"ライラ":{"type":"cool","adult":false},"龍崎薫":{"type":"passion","adult":false},"若林智香":{"type":"passion","adult":false},"脇山珠美":{"type":"cool","adult":false},"和久井留美":{"type":"cool","adult":true}};
// 通常ワード → ジャンル名（投稿時のジャンル照合用）
const NORMAL_WORDS = {"イヤホン":"日常の物","スマホ":"日常の物","充電器":"日常の物","鍵":"日常の物","財布":"日常の物","傘":"日常の物","ハンカチ":"日常の物","ティッシュ":"日常の物","マスク":"日常の物","腕時計":"日常の物","鏡":"日常の物","櫛":"日常の物","ヘアピン":"日常の物","リボン":"日常の物","帽子":"日常の物","手袋":"日常の物","マフラー":"日常の物","靴下":"日常の物","スニーカー":"日常の物","リュック":"日常の物","トートバッグ":"日常の物","ポーチ":"日常の物","ノート":"日常の物","ボールペン":"日常の物","消しゴム":"日常の物","付箋":"日常の物","定規":"日常の物","ハサミ":"日常の物","テープ":"日常の物","ホッチキス":"日常の物","スマホケース":"日常の物","イヤホンケース":"日常の物","モバイルバッテリー":"日常の物","ケーブル":"日常の物","USBメモリ":"日常の物","タブレット":"日常の物","パソコン":"日常の物","キーボード":"日常の物","マウス":"日常の物","カメラ":"日常の物","写真立て":"日常の物","アルバム":"日常の物","ポストカード":"日常の物","ステッカー":"日常の物","缶バッジ":"日常の物","アクリルスタンド":"日常の物","ぬいぐるみ":"日常の物","クッション":"日常の物","ブランケット":"日常の物","目覚まし時計":"日常の物","歯ブラシ":"日常の物","タオル":"日常の物","ヘアオイル":"日常の物","化粧水":"日常の物","ハンドクリーム":"日常の物","リップクリーム":"日常の物","日焼け止め":"日常の物","絆創膏":"日常の物","体温計":"日常の物","目薬":"日常の物","水筒":"日常の物","マグカップ":"日常の物","弁当箱":"日常の物","箸":"日常の物","スプーン":"日常の物","フォーク":"日常の物","皿":"日常の物","コップ":"日常の物","ストロー":"日常の物","保冷バッグ":"日常の物","物干し竿":"日常の物","ハンガー":"日常の物","洗剤":"日常の物","柔軟剤":"日常の物","掃除機":"日常の物","ほうき":"日常の物","ちりとり":"日常の物","雑巾":"日常の物","ゴミ袋":"日常の物","段ボール":"日常の物","電球":"日常の物","懐中電灯":"日常の物","電池":"日常の物","延長コード":"日常の物","扇風機":"日常の物","ヒーター":"日常の物","加湿器":"日常の物","空気清浄機":"日常の物","カーテン":"日常の物","ラグ":"日常の物","本棚":"日常の物","机":"日常の物","椅子":"日常の物","ソファ":"日常の物","座布団":"日常の物","こたつ":"日常の物","カレンダー":"日常の物","花瓶":"日常の物","観葉植物":"日常の物","ポスター":"日常の物","自転車":"日常の物","ヘルメット":"日常の物","定期券":"日常の物","切符":"日常の物","時刻表":"日常の物","地図":"日常の物","コンパス":"日常の物","双眼鏡":"日常の物","望遠鏡":"日常の物","虫眼鏡":"日常の物","ギター":"日常の物","ピアノ":"日常の物","バイオリン":"日常の物","ドラム":"日常の物","フルート":"日常の物","マイク":"日常の物","スピーカー":"日常の物","楽譜":"日常の物","メトロノーム":"日常の物","チューナー":"日常の物","おにぎり":"食べ物・飲み物","サンドイッチ":"食べ物・飲み物","クロワッサン":"食べ物・飲み物","メロンパン":"食べ物・飲み物","あんぱん":"食べ物・飲み物","カレーパン":"食べ物・飲み物","食パン":"食べ物・飲み物","バゲット":"食べ物・飲み物","ドーナツ":"食べ物・飲み物","ワッフル":"食べ物・飲み物","ホットケーキ":"食べ物・飲み物","クレープ":"食べ物・飲み物","プリン":"食べ物・飲み物","ゼリー":"食べ物・飲み物","ヨーグルト":"食べ物・飲み物","アイスクリーム":"食べ物・飲み物","かき氷":"食べ物・飲み物","たい焼き":"食べ物・飲み物","大判焼き":"食べ物・飲み物","団子":"食べ物・飲み物","どら焼き":"食べ物・飲み物","饅頭":"食べ物・飲み物","羊羹":"食べ物・飲み物","せんべい":"食べ物・飲み物","クッキー":"食べ物・飲み物","ビスケット":"食べ物・飲み物","チョコレート":"食べ物・飲み物","キャンディー":"食べ物・飲み物","グミ":"食べ物・飲み物","マシュマロ":"食べ物・飲み物","ポテトチップス":"食べ物・飲み物","ポップコーン":"食べ物・飲み物","ナッツ":"食べ物・飲み物","ドライフルーツ":"食べ物・飲み物","グラノーラ":"食べ物・飲み物","シリアル":"食べ物・飲み物","チーズケーキ":"食べ物・飲み物","ショートケーキ":"食べ物・飲み物","モンブラン":"食べ物・飲み物","タルト":"食べ物・飲み物","ラーメン":"食べ物・飲み物","うどん":"食べ物・飲み物","そば":"食べ物・飲み物","パスタ":"食べ物・飲み物","ピザ":"食べ物・飲み物","ハンバーガー":"食べ物・飲み物","ホットドッグ":"食べ物・飲み物","タコス":"食べ物・飲み物","カレー":"食べ物・飲み物","オムライス":"食べ物・飲み物","チャーハン":"食べ物・飲み物","餃子":"食べ物・飲み物","春巻き":"食べ物・飲み物","唐揚げ":"食べ物・飲み物","ハンバーグ":"食べ物・飲み物","ステーキ":"食べ物・飲み物","焼き魚":"食べ物・飲み物","味噌汁":"食べ物・飲み物","豚汁":"食べ物・飲み物","サラダ":"食べ物・飲み物","ポテトサラダ":"食べ物・飲み物","コロッケ":"食べ物・飲み物","メンチカツ":"食べ物・飲み物","天ぷら":"食べ物・飲み物","たこ焼き":"食べ物・飲み物","お好み焼き":"食べ物・飲み物","焼きそば":"食べ物・飲み物","鍋":"食べ物・飲み物","すき焼き":"食べ物・飲み物","しゃぶしゃぶ":"食べ物・飲み物","寿司":"食べ物・飲み物","刺身":"食べ物・飲み物","海鮮丼":"食べ物・飲み物","牛丼":"食べ物・飲み物","親子丼":"食べ物・飲み物","カツ丼":"食べ物・飲み物","弁当":"食べ物・飲み物","駅弁":"食べ物・飲み物","お茶漬け":"食べ物・飲み物","雑炊":"食べ物・飲み物","りんご":"食べ物・飲み物","みかん":"食べ物・飲み物","バナナ":"食べ物・飲み物","ぶどう":"食べ物・飲み物","いちご":"食べ物・飲み物","桃":"食べ物・飲み物","梨":"食べ物・飲み物","柿":"食べ物・飲み物","スイカ":"食べ物・飲み物","メロン":"食べ物・飲み物","レモン":"食べ物・飲み物","キウイ":"食べ物・飲み物","パイナップル":"食べ物・飲み物","マンゴー":"食べ物・飲み物","さくらんぼ":"食べ物・飲み物","ブルーベリー":"食べ物・飲み物","栗":"食べ物・飲み物","さつまいも":"食べ物・飲み物","とうもろこし":"食べ物・飲み物","枝豆":"食べ物・飲み物","コーヒー":"食べ物・飲み物","紅茶":"食べ物・飲み物","緑茶":"食べ物・飲み物","ほうじ茶":"食べ物・飲み物","麦茶":"食べ物・飲み物","ココア":"食べ物・飲み物","ミルクティー":"食べ物・飲み物","レモネード":"食べ物・飲み物","オレンジジュース":"食べ物・飲み物","ソーダ":"食べ物・飲み物","ラムネ":"食べ物・飲み物","タピオカミルクティー":"食べ物・飲み物","スムージー":"食べ物・飲み物","牛乳":"食べ物・飲み物","豆乳":"食べ物・飲み物","乳酸菌飲料":"食べ物・飲み物","スポーツドリンク":"食べ物・飲み物","炭酸水":"食べ物・飲み物","野菜ジュース":"食べ物・飲み物","トマトジュース":"食べ物・飲み物","コンビニ":"場所","スーパー":"場所","デパート":"場所","商店街":"場所","市場":"場所","パン屋":"場所","ケーキ屋":"場所","花屋":"場所","本屋":"場所","文房具店":"場所","薬局":"場所","郵便局":"場所","銀行":"場所","駅":"場所","バス停":"場所","空港":"場所","港":"場所","橋":"場所","交差点":"場所","横断歩道":"場所","公園":"場所","広場":"場所","河川敷":"場所","堤防":"場所","池":"場所","湖":"場所","海岸":"場所","砂浜":"場所","岬":"場所","灯台":"場所","山":"場所","丘":"場所","森":"場所","竹林":"場所","滝":"場所","渓谷":"場所","洞窟":"場所","牧場":"場所","農園":"場所","畑":"場所","学校":"場所","教室":"場所","図書室":"場所","体育館":"場所","校庭":"場所","音楽室":"場所","美術室":"場所","職員室":"場所","廊下":"場所","階段":"場所","図書館":"場所","博物館":"場所","美術館":"場所","水族館":"場所","動物園":"場所","植物園":"場所","プラネタリウム":"場所","映画館":"場所","劇場":"場所","コンサートホール":"場所","ライブハウス":"場所","スタジオ":"場所","レッスン室":"場所","事務所":"場所","会議室":"場所","控室":"場所","楽屋":"場所","ステージ":"場所","客席":"場所","ロビー":"場所","カフェ":"場所","レストラン":"場所","食堂":"場所","喫茶店":"場所","ラーメン屋":"場所","寿司屋":"場所","ファミレス":"場所","フードコート":"場所","屋台":"場所","弁当屋":"場所","実家":"場所","玄関":"場所","リビング":"場所","台所":"場所","庭":"場所","ベランダ":"場所","屋上":"場所","駐車場":"場所","駐輪場":"場所","物置":"場所","神社":"場所","寺":"場所","教会":"場所","城":"場所","城跡":"場所","古民家":"場所","蔵":"場所","路地":"場所","坂道":"場所","歩道橋":"場所","遊園地":"場所","観覧車":"場所","ジェットコースター":"場所","メリーゴーラウンド":"場所","ゲームセンター":"場所","カラオケ":"場所","ボウリング場":"場所","スケートリンク":"場所","キャンプ場":"場所","展望台":"場所","高架下":"場所","エレベーター":"場所","エスカレーター":"場所","トンネル":"場所","踏切":"場所","ホーム":"場所","改札":"場所","待合室":"場所","交番":"場所","病院":"場所","ため息":"行動・仕草","あくび":"行動・仕草","背伸び":"行動・仕草","独り言":"行動・仕草","早起き":"行動・仕草","寄り道":"行動・仕草","昼寝":"行動・仕草","早歩き":"行動・仕草","駆け足":"行動・仕草","深呼吸":"行動・仕草","まばたき":"行動・仕草","うなずき":"行動・仕草","首かしげ":"行動・仕草","腕組み":"行動・仕草","頬杖":"行動・仕草","指遊び":"行動・仕草","髪いじり":"行動・仕草","爪噛み":"行動・仕草","貧乏ゆすり":"行動・仕草","足踏み":"行動・仕草","口笛":"行動・仕草","鼻歌":"行動・仕草","咳払い":"行動・仕草","くしゃみ":"行動・仕草","しゃっくり":"行動・仕草","寝返り":"行動・仕草","寝言":"行動・仕草","居眠り":"行動・仕草","寝相":"行動・仕草","寝坊":"行動・仕草","掃除":"行動・仕草","洗濯":"行動・仕草","料理":"行動・仕草","皿洗い":"行動・仕草","ゴミ出し":"行動・仕草","買い出し":"行動・仕草","荷造り":"行動・仕草","片付け":"行動・仕草","模様替え":"行動・仕草","アイロンがけ":"行動・仕草","散歩":"行動・仕草","ジョギング":"行動・仕草","ストレッチ":"行動・仕草","筋トレ":"行動・仕草","ダンス練習":"行動・仕草","発声練習":"行動・仕草","リハーサル":"行動・仕草","ウォーミングアップ":"行動・仕草","クールダウン":"行動・仕草","柔軟体操":"行動・仕草","読書":"行動・仕草","勉強":"行動・仕草","宿題":"行動・仕草","復習":"行動・仕草","予習":"行動・仕草","暗記":"行動・仕草","計算":"行動・仕草","落書き":"行動・仕草","日記":"行動・仕草","メモ書き":"行動・仕草","写真撮影":"行動・仕草","自撮り":"行動・仕草","動画撮影":"行動・仕草","録音":"行動・仕草","配信":"行動・仕草","編集":"行動・仕草","投稿":"行動・仕草","調べ物":"行動・仕草","スクロール":"行動・仕草","充電待ち":"行動・仕草","朝食":"行動・仕草","お弁当":"行動・仕草","外食":"行動・仕草","間食":"行動・仕草","夜食":"行動・仕草","試食":"行動・仕草","つまみ食い":"行動・仕草","早食い":"行動・仕草","完食":"行動・仕草","食べ歩き":"行動・仕草","通勤":"行動・仕草","通学":"行動・仕草","帰宅":"行動・仕草","出発":"行動・仕草","到着":"行動・仕草","乗り換え":"行動・仕草","待ち合わせ":"行動・仕草","行列":"行動・仕草","整列":"行動・仕草","階段上り":"行動・仕草","手洗い":"行動・仕草","歯磨き":"行動・仕草","洗顔":"行動・仕草","化粧直し":"行動・仕草","髪結い":"行動・仕草","爪切り":"行動・仕草","耳掃除":"行動・仕草","整髪":"行動・仕草","着替え":"行動・仕草","靴磨き":"行動・仕草","忘れ物":"行動・仕草","落とし物":"行動・仕草","探し物":"行動・仕草","拾い物":"行動・仕草","買い忘れ":"行動・仕草","寝過ごし":"行動・仕草","乗り過ごし":"行動・仕草","待ちぼうけ":"行動・仕草","居残り":"行動・仕草","道草":"行動・仕草","塗り絵":"行動・仕草","切り絵":"行動・仕草","あやとり":"行動・仕草","けん玉":"行動・仕草","コマ回し":"行動・仕草","シャボン玉":"行動・仕草","凧揚げ":"行動・仕草","縄跳び":"行動・仕草","ラジオ体操":"行動・仕草","千羽鶴":"行動・仕草","朝":"時間・季節・天気","昼":"時間・季節・天気","夕方":"時間・季節・天気","夜":"時間・季節・天気","丑三つ時":"時間・季節・天気","明け方":"時間・季節・天気","夕暮れ":"時間・季節・天気","昼下がり":"時間・季節・天気","日の出":"時間・季節・天気","日没":"時間・季節・天気","早朝":"時間・季節・天気","午前":"時間・季節・天気","正午":"時間・季節・天気","午後":"時間・季節・天気","夕刻":"時間・季節・天気","宵":"時間・季節・天気","夜更け":"時間・季節・天気","未明":"時間・季節・天気","夜半":"時間・季節・天気","晩":"時間・季節・天気","週末":"時間・季節・天気","平日":"時間・季節・天気","休日":"時間・季節・天気","祝日":"時間・季節・天気","連休":"時間・季節・天気","月末":"時間・季節・天気","月初":"時間・季節・天気","年末":"時間・季節・天気","年始":"時間・季節・天気","年度末":"時間・季節・天気","春":"時間・季節・天気","夏":"時間・季節・天気","秋":"時間・季節・天気","冬":"時間・季節・天気","初春":"時間・季節・天気","初夏":"時間・季節・天気","盛夏":"時間・季節・天気","初秋":"時間・季節・天気","真冬":"時間・季節・天気","晩秋":"時間・季節・天気","立春":"時間・季節・天気","立夏":"時間・季節・天気","立秋":"時間・季節・天気","立冬":"時間・季節・天気","夏至":"時間・季節・天気","冬至":"時間・季節・天気","春分":"時間・季節・天気","秋分":"時間・季節・天気","梅雨":"時間・季節・天気","残暑":"時間・季節・天気","晴天":"時間・季節・天気","青空":"時間・季節・天気","曇天":"時間・季節・天気","薄曇り":"時間・季節・天気","雨天":"時間・季節・天気","夕立":"時間・季節・天気","にわか雨":"時間・季節・天気","通り雨":"時間・季節・天気","霧雨":"時間・季節・天気","小雨":"時間・季節・天気","大雨":"時間・季節・天気","豪雨":"時間・季節・天気","長雨":"時間・季節・天気","秋雨":"時間・季節・天気","春雨":"時間・季節・天気","時雨":"時間・季節・天気","氷雨":"時間・季節・天気","吹雪":"時間・季節・天気","みぞれ":"時間・季節・天気","雹":"時間・季節・天気","霧":"時間・季節・天気","霞":"時間・季節・天気","靄":"時間・季節・天気","霜":"時間・季節・天気","露":"時間・季節・天気","結露":"時間・季節・天気","氷柱":"時間・季節・天気","梅雨入り":"時間・季節・天気","梅雨明け":"時間・季節・天気","木枯らし":"時間・季節・天気","雪":"時間・季節・天気","初雪":"時間・季節・天気","粉雪":"時間・季節・天気","牡丹雪":"時間・季節・天気","積雪":"時間・季節・天気","残雪":"時間・季節・天気","雪解け":"時間・季節・天気","凍結":"時間・季節・天気","霜柱":"時間・季節・天気","寒波":"時間・季節・天気","暑さ":"時間・季節・天気","寒さ":"時間・季節・天気","猛暑":"時間・季節・天気","酷暑":"時間・季節・天気","厳寒":"時間・季節・天気","冷え込み":"時間・季節・天気","暖かさ":"時間・季節・天気","涼しさ":"時間・季節・天気","蒸し暑さ":"時間・季節・天気","肌寒さ":"時間・季節・天気","日差し":"時間・季節・天気","木漏れ日":"時間・季節・天気","夕焼け":"時間・季節・天気","朝焼け":"時間・季節・天気","星空":"時間・季節・天気","満月":"時間・季節・天気","三日月":"時間・季節・天気","新月":"時間・季節・天気","流れ星":"時間・季節・天気","虹":"時間・季節・天気","雷":"時間・季節・天気","稲妻":"時間・季節・天気","台風":"時間・季節・天気","竜巻":"時間・季節・天気","強風":"時間・季節・天気","微風":"時間・季節・天気","そよ風":"時間・季節・天気","春一番":"時間・季節・天気","秋晴れ":"時間・季節・天気","寒風":"時間・季節・天気","伝言":"人間関係・会話","約束":"人間関係・会話","内緒話":"人間関係・会話","お礼":"人間関係・会話","謝罪":"人間関係・会話","挨拶":"人間関係・会話","相談":"人間関係・会話","質問":"人間関係・会話","返事":"人間関係・会話","説明":"人間関係・会話","報告":"人間関係・会話","連絡":"人間関係・会話","紹介":"人間関係・会話","推薦":"人間関係・会話","注意":"人間関係・会話","忠告":"人間関係・会話","助言":"人間関係・会話","励まし":"人間関係・会話","慰め":"人間関係・会話","褒め言葉":"人間関係・会話","雑談":"人間関係・会話","世間話":"人間関係・会話","噂話":"人間関係・会話","昔話":"人間関係・会話","体験談":"人間関係・会話","失敗談":"人間関係・会話","自慢話":"人間関係・会話","愚痴":"人間関係・会話","文句":"人間関係・会話","言い訳":"人間関係・会話","手紙":"人間関係・会話","文通":"人間関係・会話","年賀状":"人間関係・会話","暑中見舞い":"人間関係・会話","寄せ書き":"人間関係・会話","メッセージ":"人間関係・会話","メール":"人間関係・会話","電話":"人間関係・会話","長電話":"人間関係・会話","留守電":"人間関係・会話","家族":"人間関係・会話","両親":"人間関係・会話","母親":"人間関係・会話","父親":"人間関係・会話","姉妹":"人間関係・会話","兄弟":"人間関係・会話","祖父母":"人間関係・会話","親戚":"人間関係・会話","従姉妹":"人間関係・会話","従兄弟":"人間関係・会話","友達":"人間関係・会話","親友":"人間関係・会話","幼なじみ":"人間関係・会話","クラスメイト":"人間関係・会話","同級生":"人間関係・会話","先輩":"人間関係・会話","後輩":"人間関係・会話","先生":"人間関係・会話","担任":"人間関係・会話","校長":"人間関係・会話","同僚":"人間関係・会話","上司":"人間関係・会話","部下":"人間関係・会話","マネージャー":"人間関係・会話","プロデューサー":"人間関係・会話","スタッフ":"人間関係・会話","店員":"人間関係・会話","常連":"人間関係・会話","隣人":"人間関係・会話","大家":"人間関係・会話","ファン":"人間関係・会話","観客":"人間関係・会話","聴衆":"人間関係・会話","読者":"人間関係・会話","視聴者":"人間関係・会話","応援団":"人間関係・会話","サポーター":"人間関係・会話","来客":"人間関係・会話","再会":"人間関係・会話","別れ際":"人間関係・会話","会議":"人間関係・会話","打ち合わせ":"人間関係・会話","面談":"人間関係・会話","面接":"人間関係・会話","取材":"人間関係・会話","インタビュー":"人間関係・会話","座談会":"人間関係・会話","発表会":"人間関係・会話","説明会":"人間関係・会話","反省会":"人間関係・会話","お祝い":"人間関係・会話","お見舞い":"人間関係・会話","お土産":"人間関係・会話","プレゼント":"人間関係・会話","差し入れ":"人間関係・会話","贈り物":"人間関係・会話","記念品":"人間関係・会話","花束":"人間関係・会話","色紙":"人間関係・会話","感謝状":"人間関係・会話","秘密":"人間関係・会話","本音":"人間関係・会話","建前":"人間関係・会話","冗談":"人間関係・会話","駄洒落":"人間関係・会話","言い間違い":"人間関係・会話","聞き間違い":"人間関係・会話","勘違い":"人間関係・会話","早とちり":"人間関係・会話","すれ違い":"人間関係・会話","仲直り":"人間関係・会話","喧嘩":"人間関係・会話","口論":"人間関係・会話","言い合い":"人間関係・会話","相づち":"人間関係・会話","耳打ち":"人間関係・会話","ささやき":"人間関係・会話","あだ名":"人間関係・会話","口癖":"人間関係・会話","決め台詞":"人間関係・会話","編み物":"趣味・仕事・学校","刺繍":"趣味・仕事・学校","裁縫":"趣味・仕事・学校","陶芸":"趣味・仕事・学校","書道":"趣味・仕事・学校","絵画":"趣味・仕事・学校","スケッチ":"趣味・仕事・学校","写真":"趣味・仕事・学校","プラモデル":"趣味・仕事・学校","フィギュア":"趣味・仕事・学校","詩集":"趣味・仕事・学校","漫画":"趣味・仕事・学校","アニメ":"趣味・仕事・学校","映画":"趣味・仕事・学校","ボウリング":"趣味・仕事・学校","ゲーム":"趣味・仕事・学校","将棋":"趣味・仕事・学校","囲碁":"趣味・仕事・学校","チェス":"趣味・仕事・学校","パズル":"趣味・仕事・学校","作曲":"趣味・仕事・学校","作詞":"趣味・仕事・学校","ベース":"趣味・仕事・学校","編曲":"趣味・仕事・学校","指揮":"趣味・仕事・学校","セッション":"趣味・仕事・学校","合唱":"趣味・仕事・学校","ダンス":"趣味・仕事・学校","バレエ":"趣味・仕事・学校","タップダンス":"趣味・仕事・学校","ランニング":"趣味・仕事・学校","マラソン":"趣味・仕事・学校","テニス":"趣味・仕事・学校","バスケ":"趣味・仕事・学校","サッカー":"趣味・仕事・学校","野球":"趣味・仕事・学校","登山":"趣味・仕事・学校","キャンプ":"趣味・仕事・学校","釣り":"趣味・仕事・学校","スケートボード":"趣味・仕事・学校","パン作り":"趣味・仕事・学校","製菓":"趣味・仕事・学校","園芸":"趣味・仕事・学校","家庭菜園":"趣味・仕事・学校","旅行":"趣味・仕事・学校","避暑地":"趣味・仕事・学校","森林浴":"趣味・仕事・学校","ヨガ":"趣味・仕事・学校","ピラティス":"趣味・仕事・学校","ハイキング":"趣味・仕事・学校","レッスン":"趣味・仕事・学校","ゲネプロ":"趣味・仕事・学校","オーディション":"趣味・仕事・学校","ライブ":"趣味・仕事・学校","コンサート":"趣味・仕事・学校","握手会":"趣味・仕事・学校","サイン会":"趣味・仕事・学校","チェキ会":"趣味・仕事・学校","ファンミーティング":"趣味・仕事・学校","リリイベ":"趣味・仕事・学校","撮影":"趣味・仕事・学校","収録":"趣味・仕事・学校","ラジオ":"趣味・仕事・学校","連載":"趣味・仕事・学校","コラム":"趣味・仕事・学校","記者会見":"趣味・仕事・学校","衣装合わせ":"趣味・仕事・学校","メイク":"趣味・仕事・学校","ヘアメイク":"趣味・仕事・学校","振り付け":"趣味・仕事・学校","ボイトレ":"趣味・仕事・学校","台本":"趣味・仕事・学校","セリフ":"趣味・仕事・学校","花道":"趣味・仕事・学校","舞台袖":"趣味・仕事・学校","スポットライト":"趣味・仕事・学校","ヘッドセット":"趣味・仕事・学校","イヤモニ":"趣味・仕事・学校","セットリスト":"趣味・仕事・学校","アンコール":"趣味・仕事・学校","ファンレター":"趣味・仕事・学校","グッズ":"趣味・仕事・学校","チケット":"趣味・仕事・学校","新曲":"趣味・仕事・学校","シングル":"趣味・仕事・学校","MV":"趣味・仕事・学校","CM":"趣味・仕事・学校","舞台":"趣味・仕事・学校","ミュージカル":"趣味・仕事・学校","アルバイト":"趣味・仕事・学校","自習":"趣味・仕事・学校","文化祭":"趣味・仕事・学校","体育祭":"趣味・仕事・学校","修学旅行":"趣味・仕事・学校","入学式":"趣味・仕事・学校","卒業式":"趣味・仕事・学校","黒板":"趣味・仕事・学校","下駄箱":"趣味・仕事・学校","跳び箱":"趣味・仕事・学校","貸出カード":"趣味・仕事・学校","保健室":"趣味・仕事・学校","購買部":"趣味・仕事・学校","学食":"趣味・仕事・学校","給食":"趣味・仕事・学校","制服":"趣味・仕事・学校","体操服":"趣味・仕事・学校","通知表":"趣味・仕事・学校","テスト":"趣味・仕事・学校","部活":"趣味・仕事・学校","生徒会":"趣味・仕事・学校","放課後":"趣味・仕事・学校","通学路":"趣味・仕事・学校","席替え":"趣味・仕事・学校","自由研究":"趣味・仕事・学校","読書感想文":"趣味・仕事・学校","交換日記":"趣味・仕事・学校","塾":"趣味・仕事・学校","受験":"趣味・仕事・学校","遅刻":"趣味・仕事・学校","進路相談":"趣味・仕事・学校"};
const MUHUFU_WORDS = new Set(["トイレ","浮気","キスマーク","朝帰り","ワイン","シャンパン","バー","カクテル","ウイスキー","日本酒","ホテル","スイートルーム","ベッド","シーツ","枕","シャワー","バスローブ","ルームサービス","チェックアウト","合鍵","彼のシャツ","ネクタイ","香水","口紅","キス","唇","うなじ","ピアス","指輪","タバコ","一夜限り","大人の関係","愛人","彼氏","元彼","復縁","本命","内緒","密会","同棲","深夜","真夜中","夜更かし","寝不足","寝癖","すっぴん","ネグリジェ","ボディクリーム","ストッキング","ハイヒール","助手席","ドライブ","タクシー","終電","始発","路地裏","着信履歴","不在着信","既読","DM"]);
// __GENERATED_DATA_END__

// 基本的なNGワード（露骨な表現・誹謗中傷・スパム誘導）。完全なモデレーションではない。
const NG_WORDS = [
  "死ね", "殺す", "殺して", "自殺", "首吊り",
  "sex", "セックス", "ちんこ", "まんこ", "おっぱい揉", "フェラ", "中出し", "射精",
  "援交", "パパ活", "売春", "買春", "風俗嬢",
  "http://", "https://", "www.", ".com", ".net", ".xyz", "line交換", "連絡先交換",
];

// オリジナルワードがこれらの語を含む場合、未成年アイドルとの組み合わせを拒否する
// （成人アイドルとの組み合わせは可。露骨な語は上のNG_WORDSで一律拒否される）
const ADULT_ONLY_TERMS = [
  "キス", "デート", "彼氏", "彼女", "恋人", "恋", "告白", "下着", "水着", "風呂", "シャワー",
  "ベッド", "ホテル", "色気", "セクシー", "エッチ", "抱き", "胸", "太もも", "唇", "うなじ",
  "鎖骨", "裸", "トイレ", "浮気", "朝帰り", "酒", "ビール", "ワイン", "居酒屋", "香水",
  "パジャマ", "部屋着", "深夜", "真夜中",
];
function containsAdultOnlyTerm(text) {
  return ADULT_ONLY_TERMS.some((w) => text.includes(w));
}

async function redisPipeline(commands) {
  const res = await fetch(REDIS_URL.replace(/\/$/, "") + "/pipeline", {
    method: "POST",
    headers: {
      Authorization: "Bearer " + REDIS_TOKEN,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(commands),
  });
  if (!res.ok) throw new Error("redis " + res.status);
  const data = await res.json();
  return data.map((d) => {
    if (d && d.error) throw new Error("redis: " + d.error);
    return d ? d.result : null;
  });
}

function clientIp(req) {
  return (
    String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() ||
    (req.socket && req.socket.remoteAddress) ||
    "unknown"
  );
}
function hash(s) {
  return crypto.createHash("sha256").update(s).digest("hex").slice(0, 32);
}
function cleanText(s, max) {
  return String(s || "")
    .replace(/[\u0000-\u001f\u007f]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}
function charLen(s) {
  return Array.from(s).length;
}
function containsNg(text) {
  const lower = text.toLowerCase();
  return NG_WORDS.some((w) => lower.includes(w.toLowerCase()));
}

// 投稿内容の検証（純粋関数。テスト可能）
// 戻り値: { ok:true, post:{...} } / { ok:false, status, error }
// ワード検証:
//   - 既存900語に含まれる → ジャンル（category）と🩷フラグ（muhufu）を照合。custom=false
//   - 含まれない → オリジナルワードとして受け付ける（1〜20字、URL・NGワード拒否）。custom=true
//   - 🩷60語に一致する語は🩷扱い（成人必須）。大人向けの語を含むオリジナルワードも未成年とは不可
// customフラグはクライアント申告を信用せず、サーバーで判定して保存する
function validatePost(body) {
  if (!body || typeof body !== "object") {
    return { ok: false, status: 400, error: "invalid body" };
  }
  const idol = cleanText(body.idol, 30);
  const word = cleanText(body.word, MAX_WORD + 10);
  const text = cleanText(body.text, MAX_TEXT + 10);
  const producer = cleanText(body.producer, MAX_PRODUCER);
  const muhufu = body.muhufu === true;
  const category = cleanText(body.category, 30);

  const idolInfo = IDOLS[idol];
  if (!idolInfo) return { ok: false, status: 400, error: "unknown idol" };

  if (!word || charLen(word) > MAX_WORD) {
    return { ok: false, status: 400, error: "word must be 1-" + MAX_WORD + " chars" };
  }
  if (containsNg(word)) {
    return { ok: false, status: 400, error: "ng word" };
  }

  const normalCategory = NORMAL_WORDS[word]; // 既存通常ワードならジャンル名
  const inNormal = typeof normalCategory === "string";
  const inMuhufu = MUHUFU_WORDS.has(word);
  const custom = !inNormal && !inMuhufu;

  if (inMuhufu !== muhufu) return { ok: false, status: 400, error: "muhufu flag mismatch" };
  if (inNormal && category && category !== normalCategory) {
    return { ok: false, status: 400, error: "category mismatch" };
  }
  // 🩷ワード×未成年は絶対に通さない
  if (inMuhufu && !idolInfo.adult) {
    return { ok: false, status: 400, error: "muhufu word requires adult idol" };
  }
  // 大人向けの語を含むオリジナルワード×未成年も通さない
  if (custom && containsAdultOnlyTerm(word) && !idolInfo.adult) {
    return { ok: false, status: 400, error: "adult-only word requires adult idol" };
  }

  if (!text || charLen(text) > MAX_TEXT) {
    return { ok: false, status: 400, error: "text must be 1-" + MAX_TEXT + " chars" };
  }
  if (charLen(producer) > MAX_PRODUCER) {
    return { ok: false, status: 400, error: "producer too long" };
  }
  if (containsNg(text) || containsNg(producer)) {
    return { ok: false, status: 400, error: "ng word" };
  }
  return {
    ok: true,
    post: {
      idol, type: idolInfo.type, word, muhufu: inMuhufu, custom,
      category: inMuhufu ? "🩷" : inNormal ? normalCategory : "オリジナル",
      text, producer,
    },
  };
}

async function handleGet(req, res) {
  const q = req.query || {};
  let limit = parseInt(q.limit, 10);
  if (!Number.isFinite(limit) || limit < 1) limit = 50;
  limit = Math.min(limit, GET_LIMIT_MAX);
  const idolFilter = cleanText(q.idol, 30);

  const scan = idolFilter ? GET_SCAN_MAX : limit;
  const [rawList] = await redisPipeline([["LRANGE", "uwasa:posts", 0, scan - 1]]);
  const posts = [];
  for (const raw of rawList || []) {
    let p;
    try { p = JSON.parse(raw); } catch (e) { continue; }
    if (idolFilter && p.idol !== idolFilter) continue;
    posts.push(p);
    if (posts.length >= limit) break;
  }
  if (posts.length) {
    const [likeCounts] = await redisPipeline([
      ["HMGET", "uwasa:likes", ...posts.map((p) => p.id)],
    ]);
    posts.forEach((p, i) => {
      p.likes = Number((likeCounts || [])[i]) || 0;
    });
  }
  res.setHeader("Cache-Control", "no-store");
  res.status(200).json({ enabled: true, posts });
}

async function handlePost(req, res) {
  let body = req.body;
  if (typeof body === "string") {
    try { body = JSON.parse(body); } catch (e) { body = null; }
  }
  if (!body || typeof body !== "object") {
    res.status(400).json({ error: "invalid body" });
    return;
  }
  if (body.action === "like") {
    await handleLike(req, res, body);
    return;
  }
  if (body.action !== "post") {
    res.status(400).json({ error: "unknown action" });
    return;
  }

  const v = validatePost(body);
  if (!v.ok) {
    res.status(v.status).json({ error: v.error });
    return;
  }
  const post = v.post;
  const ipHash = hash("ip:" + clientIp(req));
  const minute = Math.floor(Date.now() / 60000);
  const payloadHash = hash(ipHash + ":" + post.idol + ":" + post.word + ":" + post.text);

  const [rateCount, dedupeSet] = await redisPipeline([
    ["INCR", `uwasa:rl:${ipHash}:${minute}`],
    ["SET", `uwasa:dedupe:${payloadHash}`, "1", "EX", DEDUPE_TTL_SEC, "NX"],
  ]);
  await redisPipeline([["EXPIRE", `uwasa:rl:${ipHash}:${minute}`, 120]]);
  if (Number(rateCount) > RATE_LIMIT_PER_MIN) {
    res.status(429).json({ error: "too many requests" });
    return;
  }
  if (!dedupeSet) {
    res.status(200).json({ enabled: true, posted: false, duplicate: true });
    return;
  }

  const record = {
    id: Date.now().toString(36) + crypto.randomBytes(4).toString("hex"),
    idol: post.idol,
    type: post.type,
    word: post.word,
    muhufu: post.muhufu,
    custom: post.custom,
    category: post.category,
    text: post.text,
    producer: post.producer,
    createdAt: new Date().toISOString(),
  };
  await redisPipeline([
    ["LPUSH", "uwasa:posts", JSON.stringify(record)],
    ["LTRIM", "uwasa:posts", 0, MAX_POSTS_STORED - 1],
  ]);
  record.likes = 0;
  res.status(200).json({ enabled: true, posted: true, post: record });
}

async function handleLike(req, res, body) {
  const id = String(body.id || "");
  if (!/^[a-z0-9]{8,24}$/.test(id)) {
    res.status(400).json({ error: "invalid id" });
    return;
  }
  const ipHash = hash("ip:" + clientIp(req));
  const [setResult] = await redisPipeline([
    ["SET", `uwasa:like:${ipHash}:${id}`, "1", "EX", LIKE_DEDUPE_TTL_SEC, "NX"],
  ]);
  if (!setResult) {
    const [count] = await redisPipeline([["HGET", "uwasa:likes", id]]);
    res.status(200).json({ enabled: true, liked: false, already: true, likes: Number(count) || 0 });
    return;
  }
  const [count] = await redisPipeline([["HINCRBY", "uwasa:likes", id, 1]]);
  res.status(200).json({ enabled: true, liked: true, likes: Number(count) || 0 });
}

module.exports = async function handler(req, res) {
  if (!ENABLED) {
    // DB未連携の間は静かに無効化（抽選・カード生成はそのまま使える）
    res.status(200).json({ enabled: false, posts: [] });
    return;
  }
  try {
    if (req.method === "GET") await handleGet(req, res);
    else if (req.method === "POST") await handlePost(req, res);
    else res.status(405).json({ error: "method not allowed" });
  } catch (e) {
    res.status(502).json({ error: "posts unavailable" });
  }
};

// ローカルテスト用
module.exports._test = { validatePost, containsNg, IDOLS, NORMAL_WORDS, MUHUFU_WORDS };
