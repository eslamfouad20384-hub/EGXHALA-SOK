import streamlit as st
import pandas as pd
import numpy as np
import yfinance as yf
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from datetime import datetime

# =========================================================
# إعداد الصفحة
# =========================================================

st.set_page_config(
    page_title="مراقب مخاطر السوق المصري",
    page_icon="📊",
    layout="wide"
)

# =========================================================
# CSS
# =========================================================

st.markdown("""
<style>
.main {
    direction: rtl;
}

h1, h2, h3 {
    text-align: right;
}

div[data-testid="stMetric"] {
    direction: rtl;
}

.market-box {
    padding: 18px;
    border-radius: 14px;
    margin-bottom: 15px;
    text-align: center;
    font-size: 22px;
    font-weight: bold;
    border: 1px solid rgba(128,128,128,.25);
}

.small-note {
    font-size: 14px;
    color: #777;
}

.warning-box {
    padding: 15px;
    border-radius: 12px;
    margin-top: 10px;
    font-size: 17px;
}
</style>
""", unsafe_allow_html=True)

# =========================================================
# القائمة الاحتياطية
# =========================================================

FALLBACK_SYMBOLS = [
    "COMI.CA",
    "MFPC.CA",
    "PHDC.CA",
    "ORAS.CA",
    "HDBK.CA",
    "EFIH.CA",
    "AMES.CA",
    "INEG.CA",
    "BTFH.CA",
    "BIOC.CA",
    "CLHO.CA",
    "MBSC.CA",
    "MTIE.CA",
    "SWDY.CA",
    "ETEL.CA",
    "ABUK.CA",
    "ADIB.CA",
    "JUFO.CA",
    "TMGH.CA",
    "EMFD.CA",
    "FWRY.CA",
    "HRHO.CA",
    "CIEB.CA",
    "FAIT.CA",
    "QNBA.CA",
    "SAUD.CA",
    "CANA.CA",
    "EGAL.CA",
    "ORWE.CA",
    "SKPC.CA",
    "EKHO.CA",
    "EKHOA.CA",
    "HELI.CA",
    "OCDI.CA",
    "DAPH.CA",
    "PHAR.CA",
    "MPCO.CA",
    "MCQE.CA",
    "NIPH.CA",
    "ALCN.CA",
    "ETRS.CA",
    "ATLC.CA",
    "DOMT.CA",
    "VLMOR.CA",
    "CIHO.CA",
    "AIHC.CA",
    "ELEC.CA",
    "ACRO.CA",
    "ESRS.CA",
    "MISR.CA",
    "KASB.CA",
    "AUTO.CA",
    "MNHD.CA",
    "TAQA.CA",
    "VERT.CA",
    "CANAL.CA",
    "AMOC.CA",
    "RAYA.CA",
    "ARCC.CA",
    "ORAS.CA",
    "EGCH.CA",
    "EFID.CA",
    "ODID.CA",
    "ORHD.CA",
    "PRDC.CA",
    "ZMID.CA",
    "ISPH.CA",
    "MICH.CA",
    "MEPA.CA",
    "RMDA.CA",
    "FMC.CA",
    "CIRA.CA",
    "SPMD.CA",
    "BINV.CA",
    "UNIT.CA",
    "AMER.CA",
    "TALM.CA",
    "EDBM.CA",
    "LCSW.CA",
    "ICFC.CA",
    "ODIN.CA",
    "RACC.CA",
    "MOIL.CA",
    "IRON.CA",
    "ELSH.CA",
    "ORAS.CA",
    "ABRD.CA",
    "ACGC.CA",
    "UEGC.CA",
    "AIVC.CA",
    "MENA.CA",
    "ARAB.CA",
    "NCCW.CA",
    "OIH.CA",
    "SCFM.CA",
    "AFMC.CA",
    "AMIA.CA",
    "PRMH.CA",
    "MPRC.CA",
    "CSAG.CA",
    "DTPP.CA",
    "EGTS.CA",
    "ELNA.CA",
    "RAKT.CA",
    "SKPC.CA",
    "FREN.CA",
    "EAST.CA",
    "EGAS.CA",
    "TANM.CA",
    "MASR.CA",
    "MTHR.CA",
    "BODA.CA",
    "ELSH.CA",
    "SUGR.CA",
    "AFDI.CA",
    "INOH.CA",
    "ALEX.CA",
    "GSSC.CA",
    "NILE.CA",
    "RREI.CA",
    "MPCI.CA",
    "MOBG.CA",
    "MILS.CA",
    "UPMS.CA",
    "UASG.CA",
    "SCTS.CA",
    "FILA.CA",
    "MEGM.CA",
    "ALCN.CA",
    "BIOC.CA",
    "MPCO.CA",
    "PHAR.CA",
    "DAPH.CA",
]

# إزالة التكرارات
FALLBACK_SYMBOLS = list(dict.fromkeys(FALLBACK_SYMBOLS))


# =========================================================
# قراءة الأسهم
# =========================================================

@st.cache_data(ttl=3600)
def load_symbols():

    file_path = Path("egx100_symbols.csv")

    if file_path.exists():

        try:
            df = pd.read_csv(file_path)

            possible_columns = [
                "yahoo_symbol",
                "symbol",
                "ticker",
                "code"
            ]

            selected = None

            for col in possible_columns:
                if col in df.columns:
                    selected = col
                    break

            if selected is not None:

                symbols = (
                    df[selected]
                    .dropna()
                    .astype(str)
                    .str.strip()
                    .tolist()
                )

                cleaned = []

                for s in symbols:

                    if not s:
                        continue

                    if not s.upper().endswith(".CA"):
                        s = s.upper() + ".CA"

                    cleaned.append(s)

                cleaned = list(dict.fromkeys(cleaned))

                if len(cleaned) >= 10:
                    return cleaned, "ملف egx100_symbols.csv"

        except Exception:
            pass

    return FALLBACK_SYMBOLS, "القائمة الاحتياطية"


# =========================================================
# تحميل البيانات
# =========================================================

@st.cache_data(ttl=900, show_spinner=False)
def download_market_data(symbols, period="1y"):

    result = {}

    def get_one(symbol):

        try:

            df = yf.download(
                symbol,
                period=period,
                interval="1d",
                auto_adjust=False,
                progress=False,
                threads=False
            )

            if df is None or df.empty:
                return symbol, None

            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)

            required = ["Close", "Volume"]

            for col in required:
                if col not in df.columns:
                    return symbol, None

            df = df[["Close", "Volume"]].copy()

            df = df.dropna()

            if len(df) < 60:
                return symbol, None

            return symbol, df

        except Exception:
            return symbol, None

    with ThreadPoolExecutor(max_workers=8) as executor:

        futures = [
            executor.submit(get_one, symbol)
            for symbol in symbols
        ]

        for future in as_completed(futures):

            symbol, df = future.result()

            if df is not None:
                result[symbol] = df

    return result


# =========================================================
# مؤشرات فنية
# =========================================================

def calculate_rsi(close, period=14):

    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.rolling(period).mean()
    avg_loss = loss.rolling(period).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)

    rsi = 100 - (100 / (1 + rs))

    return rsi


def calculate_indicators(df):

    out = df.copy()

    close = out["Close"]
    volume = out["Volume"]

    out["EMA20"] = close.ewm(span=20, adjust=False).mean()
    out["EMA50"] = close.ewm(span=50, adjust=False).mean()
    out["EMA200"] = close.ewm(span=200, adjust=False).mean()

    out["RSI"] = calculate_rsi(close)

    out["Volume_MA20"] = volume.rolling(20).mean()

    out["Volume_Ratio"] = (
        volume /
        out["Volume_MA20"].replace(0, np.nan)
    )

    out["Return_5"] = close.pct_change(5) * 100
    out["Return_20"] = close.pct_change(20) * 100

    out["High_20"] = close.rolling(20).max()
    out["Low_20"] = close.rolling(20).min()

    return out


# =========================================================
# تحليل كل سهم
# =========================================================

def analyze_symbol(symbol, df):

    try:

        d = calculate_indicators(df)

        last = d.iloc[-1]

        price = float(last["Close"])

        ema20 = float(last["EMA20"])
        ema50 = float(last["EMA50"])

        ema200 = (
            float(last["EMA200"])
            if pd.notna(last["EMA200"])
            else np.nan
        )

        rsi = (
            float(last["RSI"])
            if pd.notna(last["RSI"])
            else np.nan
        )

        volume_ratio = (
            float(last["Volume_Ratio"])
            if pd.notna(last["Volume_Ratio"])
            else np.nan
        )

        return_5 = (
            float(last["Return_5"])
            if pd.notna(last["Return_5"])
            else 0
        )

        return_20 = (
            float(last["Return_20"])
            if pd.notna(last["Return_20"])
            else 0
        )

        return {
            "الرمز": symbol,
            "السعر": price,
            "فوق EMA20": price > ema20 if np.isfinite(ema20) else False,
            "فوق EMA50": price > ema50 if np.isfinite(ema50) else False,
            "فوق EMA200": price > ema200 if np.isfinite(ema200) else False,
            "RSI": rsi,
            "نسبة الحجم": volume_ratio,
            "عائد 5 أيام": return_5,
            "عائد 20 يوم": return_20,
            "آخر جلسة": d.index[-1].strftime("%Y-%m-%d")
        }

    except Exception:
        return None


# =========================================================
# حساب مخاطر السوق
# =========================================================

def calculate_market_risk(results):

    df = pd.DataFrame(results)

    if df.empty:
        return None, df

    total = len(df)

    # -----------------------------------------------------
    # اتساع السوق
    # -----------------------------------------------------

    above20 = df["فوق EMA20"].mean() * 100
    above50 = df["فوق EMA50"].mean() * 100
    above200 = df["فوق EMA200"].mean() * 100

    # -----------------------------------------------------
    # التشبع الشرائي
    # -----------------------------------------------------

    valid_rsi = df["RSI"].dropna()

    if len(valid_rsi):

        overbought = (
            (valid_rsi >= 70).mean() * 100
        )

        weak_rsi = (
            (valid_rsi < 45).mean() * 100
        )

        avg_rsi = valid_rsi.mean()

    else:

        overbought = 0
        weak_rsi = 0
        avg_rsi = 50

    # -----------------------------------------------------
    # السيولة / الحجم
    # -----------------------------------------------------

    volume_data = df["نسبة الحجم"].dropna()

    if len(volume_data):

        avg_volume_ratio = volume_data.mean()

        volume_weak = (
            (volume_data < 0.8).mean() * 100
        )

    else:

        avg_volume_ratio = 1
        volume_weak = 0

    # -----------------------------------------------------
    # الزخم
    # -----------------------------------------------------

    avg_return_5 = df["عائد 5 أيام"].mean()
    avg_return_20 = df["عائد 20 يوم"].mean()

    negative_5 = (
        (df["عائد 5 أيام"] < 0).mean() * 100
    )

    negative_20 = (
        (df["عائد 20 يوم"] < 0).mean() * 100
    )

    # =====================================================
    # درجة الخطر
    # =====================================================

    risk = 0

    # ضعف EMA20
    if above20 < 30:
        risk += 18
    elif above20 < 45:
        risk += 12
    elif above20 < 55:
        risk += 6

    # ضعف EMA50
    if above50 < 30:
        risk += 18
    elif above50 < 45:
        risk += 12
    elif above50 < 55:
        risk += 6

    # ضعف EMA200
    if above200 < 35:
        risk += 14
    elif above200 < 50:
        risk += 8

    # تشبع شرائي
    if overbought > 40:
        risk += 10
    elif overbought > 25:
        risk += 6

    # ضعف RSI
    if avg_rsi < 42:
        risk += 12
    elif avg_rsi < 48:
        risk += 6

    # ضعف الحجم / السيولة
    if volume_weak > 60:
        risk += 10
    elif volume_weak > 40:
        risk += 5

    # الزخم قصير الأجل
    if negative_5 > 65:
        risk += 10
    elif negative_5 > 50:
        risk += 6

    # الزخم متوسط الأجل
    if negative_20 > 65:
        risk += 8
    elif negative_20 > 50:
        risk += 4

    risk = min(100, max(0, int(round(risk))))

    # =====================================================
    # تصنيف السوق
    # =====================================================

    if risk < 30:

        status = "🟢 مستقر"
        action = "شراء طبيعي"
        description = (
            "السوق لا يظهر حاليًا إشارات قوية على تصحيح واسع."
        )

    elif risk < 50:

        status = "🟡 حذر"
        action = "شراء انتقائي"
        description = (
            "بدأت تظهر بعض إشارات الضعف، والأفضل تجنب الدخول بكامل السيولة."
        )

    elif risk < 70:

        status = "🟠 تصحيح محتمل"
        action = "تقليل حجم الدخول"
        description = (
            "هناك مجموعة واضحة من إشارات الضعف، ويُفضل انتظار تأكيد قبل زيادة المراكز."
        )

    else:

        status = "🔴 خطر تصحيح مرتفع"
        action = "انتظار تأكيد"
        description = (
            "مؤشرات السوق تشير إلى ضعف واسع نسبيًا، والحذر من فتح مراكز كبيرة."
        )

    # =====================================================
    # تحديد الأسباب
    # =====================================================

    reasons = []

    if above20 < 45:
        reasons.append("ضعف عدد الأسهم فوق EMA20")

    if above50 < 45:
        reasons.append("ضعف عدد الأسهم فوق EMA50")

    if above200 < 50:
        reasons.append("ضعف الاتجاه طويل الأجل")

    if overbought > 30:
        reasons.append("ارتفاع نسبة الأسهم المتشبعة شرائيًا")

    if avg_rsi < 45:
        reasons.append("ضعف متوسط RSI")

    if negative_5 > 50:
        reasons.append("تراجع عدد كبير من الأسهم خلال 5 أيام")

    if negative_20 > 50:
        reasons.append("ضعف الزخم خلال 20 يوم")

    if volume_weak > 50:
        reasons.append("ضعف النشاط مقارنة بمتوسط التداول")

    if not reasons:
        reasons.append("لا توجد إشارة ضغط رئيسية واضحة")

    market = {

        "درجة الخطر": risk,
        "حالة السوق": status,
        "الإجراء": action,
        "الوصف": description,

        "فوق EMA20": above20,
        "فوق EMA50": above50,
        "فوق EMA200": above200,

        "متوسط RSI": avg_rsi,
        "تشبع شرائي": overbought,

        "متوسط نسبة الحجم": avg_volume_ratio,
        "ضعف السيولة": volume_weak,

        "متوسط عائد 5 أيام": avg_return_5,
        "متوسط عائد 20 يوم": avg_return_20,

        "الأسهم السلبية 5 أيام": negative_5,
        "الأسهم السلبية 20 يوم": negative_20,

        "الأسباب": reasons,

        "عدد الأسهم": total
    }

    return market, df


# =========================================================
# الواجهة
# =========================================================

st.title("📊 مراقب مخاطر تصحيح السوق المصري")

st.markdown(
    """
    **الأداة دي مستقلة عن نظام اختيار الأسهم.**  
    هدفها الأساسي إنها تقولك حالة السوق العامة وهل المخاطرة زادت قبل ما تزود شراء.
    """
)

# =========================================================
# Sidebar
# =========================================================

st.sidebar.header("⚙️ الإعدادات")

period = st.sidebar.selectbox(
    "الفترة التاريخية",
    ["6mo", "1y", "2y"],
    index=1
)

max_stocks = st.sidebar.slider(
    "عدد الأسهم للتحليل",
    min_value=20,
    max_value=150,
    value=100,
    step=10
)

workers = st.sidebar.slider(
    "عدد العمليات المتوازية",
    min_value=2,
    max_value=12,
    value=8
)

st.sidebar.markdown("---")

st.sidebar.markdown(
    """
    **ملاحظة:**  
    السعر والبيانات يتم الحصول عليها من بيانات Yahoo Finance اليومية.
    """
)

# =========================================================
# الأسهم
# =========================================================

symbols, source_name = load_symbols()

symbols = symbols[:max_stocks]

st.info(
    f"📌 مصدر الأسهم: **{source_name}** — "
    f"عدد الأسهم: **{len(symbols)}**"
)

# =========================================================
# زر التحليل
# =========================================================

if st.button("🚀 تحليل مخاطر السوق الآن", type="primary"):

    progress = st.progress(0)

    status_text = st.empty()

    status_text.write("جاري تحميل بيانات السوق...")

    data = download_market_data(
        symbols,
        period=period
    )

    progress.progress(40)

    status_text.write(
        f"تم تحميل بيانات {len(data)} سهم. جاري تحليل السوق..."
    )

    results = []

    total = len(data)

    for i, (symbol, df) in enumerate(data.items()):

        result = analyze_symbol(
            symbol,
            df
        )

        if result is not None:
            results.append(result)

        progress.progress(
            40 + int(
                ((i + 1) / max(total, 1)) * 50
            )
        )

    progress.progress(100)

    status_text.write("تم الانتهاء من التحليل.")

    market, stocks_df = calculate_market_risk(results)

    if market is None:

        st.error(
            "لم يتم الحصول على بيانات كافية لتحليل السوق."
        )

        st.stop()

    # =====================================================
    # النتيجة الرئيسية
    # =====================================================

    st.markdown("---")

    st.subheader("🚦 حالة السوق الحالية")

    risk = market["درجة الخطر"]

    if risk < 30:
        box_color = "rgba(0, 180, 80, 0.15)"

    elif risk < 50:
        box_color = "rgba(240, 190, 0, 0.15)"

    elif risk < 70:
        box_color = "rgba(255, 140, 0, 0.15)"

    else:
        box_color = "rgba(220, 40, 40, 0.15)"

    st.markdown(
        f"""
        <div class="market-box"
             style="background:{box_color};">

            {market["حالة السوق"]}

            <br>

            خطر التصحيح:
            <strong>{risk}/100</strong>

            <br>

            {market["الإجراء"]}

        </div>
        """,
        unsafe_allow_html=True
    )

    st.write(market["الوصف"])

    # =====================================================
    # المقاييس
    # =====================================================

    c1, c2, c3, c4 = st.columns(4)

    with c1:

        st.metric(
            "خطر التصحيح",
            f'{risk}/100'
        )

    with c2:

        st.metric(
            "فوق EMA20",
            f'{market["فوق EMA20"]:.1f}%'
        )

    with c3:

        st.metric(
            "فوق EMA50",
            f'{market["فوق EMA50"]:.1f}%'
        )

    with c4:

        st.metric(
            "فوق EMA200",
            f'{market["فوق EMA200"]:.1f}%'
        )

    # =====================================================
    # التفاصيل
    # =====================================================

    st.markdown("---")

    st.subheader("📊 مؤشرات ضغط السوق")

    c1, c2, c3, c4 = st.columns(4)

    with c1:

        st.metric(
            "متوسط RSI",
            f'{market["متوسط RSI"]:.1f}'
        )

    with c2:

        st.metric(
            "تشبع شرائي",
            f'{market["تشبع شرائي"]:.1f}%'
        )

    with c3:

        st.metric(
            "متوسط نسبة الحجم",
            f'{market["متوسط نسبة الحجم"]:.2f}x'
        )

    with c4:

        st.metric(
            "أسهم سلبية 5 أيام",
            f'{market["الأسهم السلبية 5 أيام"]:.1f}%'
        )

    # =====================================================
    # أسباب الخطر
    # =====================================================

    st.markdown("---")

    st.subheader("⚠️ أسباب درجة الخطر")

    for reason in market["الأسباب"]:

        st.write(
            f"• {reason}"
        )

    # =====================================================
    # جدول السوق
    # =====================================================

    st.markdown("---")

    st.subheader("📋 ملخص السوق")

    summary = pd.DataFrame({
        "المؤشر": [
            "عدد الأسهم",
            "الأسهم فوق EMA20",
            "الأسهم فوق EMA50",
            "الأسهم فوق EMA200",
            "متوسط RSI",
            "الأسهم المتشبعة شرائيًا",
            "متوسط نسبة الحجم",
            "الأسهم السلبية خلال 5 أيام",
            "الأسهم السلبية خلال 20 يوم"
        ],

        "القيمة": [
            market["عدد الأسهم"],
            f'{market["فوق EMA20"]:.1f}%',
            f'{market["فوق EMA50"]:.1f}%',
            f'{market["فوق EMA200"]:.1f}%',
            f'{market["متوسط RSI"]:.1f}',
            f'{market["تشبع شرائي"]:.1f}%',
            f'{market["متوسط نسبة الحجم"]:.2f}x',
            f'{market["الأسهم السلبية 5 أيام"]:.1f}%',
            f'{market["الأسهم السلبية 20 يوم"]:.1f}%'
        ]
    })

    st.dataframe(
        summary,
        use_container_width=True,
        hide_index=True
    )

    # =====================================================
    # جدول الأسهم
    # =====================================================

    st.markdown("---")

    st.subheader("📈 حالة الأسهم داخل السوق")

    display_df = stocks_df.copy()

    display_df["RSI"] = display_df["RSI"].round(1)

    display_df["نسبة الحجم"] = (
        display_df["نسبة الحجم"]
        .round(2)
    )

    display_df["عائد 5 أيام"] = (
        display_df["عائد 5 أيام"]
        .round(2)
        .astype(str)
        + "%"
    )

    display_df["عائد 20 يوم"] = (
        display_df["عائد 20 يوم"]
        .round(2)
        .astype(str)
        + "%"
    )

    display_df = display_df[
        [
            "الرمز",
            "السعر",
            "RSI",
            "نسبة الحجم",
            "عائد 5 أيام",
            "عائد 20 يوم",
            "آخر جلسة"
        ]
    ]

    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True
    )

    # =====================================================
    # تنبيه نهائي
    # =====================================================

    st.markdown("---")

    if risk < 30:

        st.success(
            "🟢 السوق مستقر نسبيًا. لا توجد حاليًا إشارات واسعة على تصحيح."
        )

    elif risk < 50:

        st.warning(
            "🟡 السوق بدأ يحتاج حذر. الأفضل التركيز على الأسهم الأقوى وعدم مطاردة الأسعار."
        )

    elif risk < 70:

        st.warning(
            "🟠 توجد إشارات تصحيح محتملة. الأفضل تقليل حجم الدخول وانتظار تأكيد الحركة."
        )

    else:

        st.error(
            "🔴 مستوى المخاطرة مرتفع. السوق يظهر ضعفًا واسعًا؛ الحذر من زيادة المراكز بقوة."
        )

    st.caption(
        f"آخر تحديث للتحليل: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )

else:

    st.markdown("---")

    st.info(
        "اضغط **🚀 تحليل مخاطر السوق الآن** لبدء الفحص."
    )

    st.markdown(
        """
        ### 🔎 الأداة بتدور على إيه؟

        **1️⃣ اتساع السوق**  
        هل معظم الأسهم فوق EMA20 وEMA50 وEMA200؟

        **2️⃣ الزخم**  
        هل الأسهم بتكسب ولا عدد الأسهم الهابطة بيزيد؟

        **3️⃣ التشبع الشرائي**  
        هل السوق سخن زيادة ومحتاج تصحيح؟

        **4️⃣ السيولة والنشاط**  
        هل التداول بيدعم الحركة ولا النشاط بدأ يضعف؟

        **5️⃣ الاتجاه العام**  
        هل السوق محافظ على اتجاهه ولا بدأ يفقد قوته؟

        ### 🎯 الهدف

        الأداة **مش بتتنبأ بالمستقبل بشكل قطعي**.

        هي بتحول مجموعة من إشارات السوق إلى
        **درجة مخاطر من 0 إلى 100**
        تساعدك تعرف إمتى تكون هجومي وإمتى تقلل المخاطرة.
        """
    )
