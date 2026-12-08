"""Arabic for every row of the feed.

The feed is read on an Arabic screen. The English `title`, `angle` and `fit_basis` fields stay
exactly as they are, and every row also carries `title_ar`, `angle_ar` and `fit_ar` so the page
reads in Arabic without the app translating anything.

Where the Arabic comes from is recorded, never guessed quietly:
  title_ar_source "source"          the topic was fetched in Arabic and this is its own title
  title_ar_source "engine_glossary" the engine rendered the headline from its own Arabic glossary;
                                    `title_ar_coverage` says what share of the headline's words the
                                    glossary covered, so a thin rendering is visible, not hidden
  title_ar_source "field_only"      nothing in the headline was in the glossary, so the row names
                                    only its field in Arabic
`angle_ar` and `fit_ar` are written from the engine's own templates, so they are complete Arabic
sentences and carry no coverage question.
"""
import re

ARABIC_RE = re.compile(r"[\u0600-\u06FF]")


def is_arabic(text):
    return bool(ARABIC_RE.search(text or ""))


# The estate's own Arabic names, so the page says «عالم واحد» and not oneworld-explained.
PROPERTIES = {
    "sharh-bebasata": {"ar": "شرح ببساطة"}, "simple-science": {"ar": "علم بسيط"},
    "ulum-basita-science": {"ar": "علوم بسيطة"}, "star-stories": {"ar": "حكايات النجوم"},
    "history-civilizations": {"ar": "تاريخ وحضارات"},
    "arabic-animal-world": {"ar": "عالم الحيوان"},
    "little-hearts-world": {"ar": "عالم القلوب الصغيرة"},
    "english-bel-arabiyy": {"ar": "إنجليزي بالعربي"},
    "architecture-engineer": {"ar": "معماري ومهندس"},
    "mystery-puzzles": {"ar": "ألغاز وغموض"},
    "mostaqbal-alalam": {"ar": "مستقبل العالم"},
    "oneworld-explained": {"ar": "عالم واحد"}, "thikaa": {"ar": "ذكاء"},
    "adawatik": {"ar": "أدواتك"}, "brands": {"ar": "براندات"},
}

FIELD_AR = {
    "ai": "الذكاء الاصطناعي", "science": "العلوم", "space": "الفضاء", "health": "الصحة",
    "money": "المال والأسواق", "business": "الأعمال", "sport": "الرياضة",
    "entertainment": "الترفيه", "kids": "الأطفال", "home": "المنزل", "cars": "السيارات",
    "travel": "السفر", "tech": "التقنية", "food": "الطعام", "history": "التاريخ",
    "mystery": "الغموض والألغاز", "education": "التعليم", "politics": "السياسة",
    "weather": "الطقس", "religion": "الدين",
}

FRAME_AR = {
    "why": "السبب", "howto": "كيف تعمل", "numbers": "الأرقام", "safety": "السلامة",
    "compare": "المقارنة", "opinion": "الرأي", "result": "النتيجة", "reaction": "ردود الفعل",
    "depth": "التعمق",
}

PROPERTY_AR = {slug: (d.get("ar") or slug) for slug, d in PROPERTIES.items()}

# The engine's Arabic reading of the words that carry a headline: names, places and the ordinary
# nouns of a news story, in the three source languages the run actually reads. Not a translator:
# a word not here stays out of the Arabic rendering rather than being guessed.
GLOSSARY = {
    # names and organisations
    "nasa": "ناسا", "openai": "أوبن إيه آي", "chatgpt": "شات جي بي تي", "altman": "سام ألتمان",
    "microsoft": "مايكروسوفت", "google": "جوجل", "apple": "آبل", "amazon": "أمازون",
    "meta": "ميتا", "facebook": "فيسبوك", "tesla": "تسلا", "musk": "إيلون ماسك",
    "nvidia": "إنفيديا", "spacex": "سبيس إكس", "anthropic": "أنثروبيك", "deepseek": "ديب سيك",
    "oxford": "أكسفورد", "harvard": "هارفارد", "soluna": "سولونا", "roman": "رومان",
    "eu": "الاتحاد الأوروبي", "european union": "الاتحاد الأوروبي", "white house": "البيت الأبيض",
    "congress": "الكونجرس", "government": "الحكومة", "regierung": "الحكومة", "gobierno": "الحكومة",
    "ministry": "الوزارة", "minister": "الوزير", "president": "الرئيس", "trump": "ترامب",
    "putin": "بوتين", "united states": "الولايات المتحدة", "us": "الولايات المتحدة",
    "china": "الصين", "chinese": "الصينية", "russia": "روسيا", "india": "الهند", "egypt": "مصر",
    "cairo": "القاهرة", "saudi": "السعودية", "japan": "اليابان", "germany": "ألمانيا",
    "france": "فرنسا", "britain": "بريطانيا", "london": "لندن", "israel": "إسرائيل",
    "gaza": "غزة", "ukraine": "أوكرانيا", "world": "العالم", "welt": "العالم", "mundo": "العالم",
    # money and business
    "ipo": "طرح عام أولي", "bitcoin": "بيتكوين", "ethereum": "إيثيريوم", "crypto": "العملات الرقمية",
    "price": "السعر", "prices": "الأسعار", "preise": "الأسعار", "precios": "الأسعار",
    "market": "السوق", "markt": "السوق", "mercado": "السوق", "stock": "السهم", "stocks": "الأسهم",
    "gold": "الذهب", "dollar": "الدولار", "oil": "النفط", "inflation": "التضخم",
    "bank": "البنك", "banks": "البنوك", "tax": "الضريبة", "salary": "الراتب", "job": "الوظائف",
    "jobs": "الوظائف", "company": "شركة", "unternehmen": "شركة", "million": "مليون",
    "millions": "ملايين", "millionen": "ملايين", "millones": "ملايين", "deal": "صفقة",
    "earnings": "الأرباح", "economy": "الاقتصاد", "trade": "التجارة", "tariff": "الرسوم الجمركية",
    # science and health
    "telescope": "تلسكوب", "telescopio": "تلسكوب", "weltraumteleskop": "تلسكوب فضائي",
    "space": "الفضاء", "mars": "المريخ", "moon": "القمر", "mond": "القمر", "luna": "القمر",
    "planet": "كوكب", "planeten": "كواكب", "planeta": "كوكب", "star": "نجم", "stars": "نجوم",
    "sterne": "نجوم", "estrellas": "نجوم", "galaxy": "مجرة", "satellite": "قمر صناعي",
    "rocket": "صاروخ", "asteroid": "كويكب", "images": "صور", "image": "صورة", "bilder": "صور",
    "imágenes": "صور", "imagenes": "صور", "first": "أول", "erste": "أول", "primeras": "أول",
    "neuem": "جديد", "neu": "جديد", "nuevo": "جديد", "new": "جديد", "study": "دراسة",
    "studie": "دراسة", "estudio": "دراسة", "research": "بحث", "forschung": "بحث",
    "scientist": "علماء", "scientists": "علماء", "wissenschaftler": "علماء", "científicos": "علماء",
    "discovery": "اكتشاف", "entdeckung": "اكتشاف", "descubrimiento": "اكتشاف",
    "revela": "كشف", "veröffentlicht": "نشر", "climate": "المناخ", "klima": "المناخ",
    "clima": "المناخ", "vaccine": "لقاح", "cancer": "السرطان", "heart": "القلب",
    "diabetes": "السكري", "health": "الصحة", "gesundheit": "الصحة", "salud": "الصحة",
    "doctor": "طبيب", "hospital": "مستشفى", "virus": "فيروس", "disease": "مرض",
    # technology and policy
    "ai": "الذكاء الاصطناعي", "artificial intelligence": "الذكاء الاصطناعي", "robot": "روبوت",
    "chip": "شريحة", "chips": "شرائح", "battery": "بطارية", "energy": "الطاقة",
    "solar": "الطاقة الشمسية", "data": "البيانات", "privacy": "الخصوصية",
    "encryption": "التشفير", "phone": "هاتف", "app": "تطبيق", "internet": "الإنترنت",
    "security": "الأمن", "law": "قانون", "court": "محكمة", "police": "الشرطة",
    "election": "انتخابات", "war": "الحرب", "krieg": "الحرب", "guerra": "الحرب",
    "peace": "السلام", "report": "تقرير", "bericht": "تقرير", "informe": "تقرير",
    # everyday life
    "university": "جامعة", "students": "طلاب", "school": "مدرسة", "teacher": "مدرس",
    "exam": "امتحان", "weather": "الطقس", "rain": "المطر", "heat": "الحرارة",
    "storm": "عاصفة", "earthquake": "زلزال", "flood": "فيضان", "water": "المياه",
    "food": "الغذاء", "baby": "طفل", "children": "أطفال", "kids": "أطفال", "sleep": "النوم",
    "screen": "الشاشة", "football": "كرة القدم", "match": "مباراة", "team": "فريق",
    "player": "لاعب", "film": "فيلم", "movie": "فيلم", "music": "الموسيقى",
    "died": "وفاة", "death": "وفاة", "killed": "مقتل", "arrested": "اعتقال",
    "investigation": "تحقيق", "year": "عام", "year": "عام", "jahr": "عام", "año": "عام",
    "people": "الناس", "menschen": "الناس", "gente": "الناس",
}

# Words that carry no subject of their own; they neither count toward coverage nor reach the page.
SKIP = set("""
the a an of in on at to for from by with and or but as is are was were be been will would can
could may might has have had its it this that these those his her their our your not no more
than about after before over under into out up down says said say new news live update updates
el la los las un una de del en y con por para que se su sus al es son como más pero
der die das des dem den ein eine einer und oder in im am zu zum zur von vom mit auf für ist
sind war wird werden hat haben nicht auch nach vor bei aus über unter neue neuer neuen
""".split())

TOKEN_RE = re.compile(r"[0-9A-Za-zÀ-ÿ\u0600-\u06FF'’-]+")


# Glossary keys that name a thing rather than describe one: the head of an Arabic headline.
NAMES = set("""
nasa openai chatgpt altman microsoft google apple amazon meta facebook tesla musk nvidia spacex
anthropic deepseek oxford harvard soluna roman eu european union white house congress government
regierung gobierno ministry minister president trump putin united states us china russia india
egypt cairo saudi japan germany france britain london israel gaza ukraine world welt mundo
""".split())


def _gloss_keys():
    """Longest first, so 'artificial intelligence' wins over 'ai' and 'european union' over 'eu'."""
    return sorted(GLOSSARY, key=lambda k: (-len(k.split()), -len(k)))


_KEYS = _gloss_keys()


def title_ar(title, existing_ar=None, field=None):
    """Arabic headline for a row, with where it came from and how much of the headline it covers."""
    if existing_ar and is_arabic(existing_ar):
        return {"text": existing_ar, "source": "source", "coverage": 1.0}
    if title and is_arabic(title):
        return {"text": title, "source": "source", "coverage": 1.0}
    low = (title or "").lower()
    tokens = TOKEN_RE.findall(low)
    covered = [False] * len(tokens)
    picked = []
    for key in _KEYS:
        kt = key.split()
        n = len(kt)
        for i in range(0, len(tokens) - n + 1):
            if any(covered[i:i + n]):
                continue
            if tokens[i:i + n] == kt:
                for j in range(i, i + n):
                    covered[j] = True
                picked.append((i, key, GLOSSARY[key]))
                break
    content = [i for i, t in enumerate(tokens) if t not in SKIP]
    hit = [i for i in content if covered[i]]
    coverage = round(len(hit) / float(len(content)), 2) if content else 0.0
    seq = [(key, w) for _, key, w in sorted(picked)]
    seen, ordered = set(), []
    for key, w in seq:
        if w not in seen:
            seen.add(w)
            ordered.append((key, w))
    if not ordered:
        label = FIELD_AR.get(field or "", "قصة")
        return {"text": label, "source": "field_only", "coverage": 0.0}
    subject = next((w for key, w in ordered if key in NAMES), None)
    if subject:
        body = [w for key, w in ordered if w != subject][:5]
        text = subject + (": " + " ".join(body) if body else "")
    else:
        text = " ".join(w for _, w in ordered[:6])
    return {"text": text, "source": "engine_glossary", "coverage": coverage}


def term_ar(term):
    """Arabic for a matched term where the glossary has it; the term itself otherwise."""
    t = (term or "").strip().lower()
    return GLOSSARY.get(t, term)


def fit_ar(niche, field=None, reason=None):
    """Arabic sentence for why a topic fits a blog, or why nothing fits it."""
    if niche:
        slug = niche.get("slug")
        name = PROPERTY_AR.get(slug) or niche.get("name") or slug
        parts = []
        terms = []
        for key in ("lexicon_hits", "seed_hits", "subject_hits"):
            for t in (niche.get(key) or []):
                a = term_ar(t)
                if a not in terms:
                    terms.append(a)
        if terms:
            parts.append("كلمات مطابقة: " + "، ".join(terms[:5]))
        if niche.get("field_hit"):
            parts.append("مجال %s مذكور في موضوع المدونة" % FIELD_AR.get(field or "", field or ""))
        return "يناسب «%s»: %s" % (name, "؛ ".join(parts) if parts else "تطابق من فهرس المواقع")
    r = (reason or "").lower()
    if "sport" in r:
        return "مستبعد: الرياضة، ولا موقع في الشبكة يغطيها"
    if "religious" in r:
        return "مستبعد: إعلان تسجيل أو تعيين في مؤسسة دينية"
    if "no blog" in r:
        return "لا مدونة في الفهرس تغطي كلمات هذا الموضوع أو مجاله (%s)" % FIELD_AR.get(
            field or "", field or "")
    return "لا مطابقة في الفهرس (%s)" % FIELD_AR.get(field or "", field or "")


def angle_ar(missing, covered=None):
    """Arabic for the unused-angle line, from the same frame lists the English line uses."""
    if missing:
        names = [FRAME_AR.get(f, f) for f in missing]
        return "اكتبه من زاوية %s: لا عنوان من العناوين المسحوبة يغطيها" % "، ".join(names)
    return "كل الزوايا المتوقعة مغطاة؛ الفرصة في العمق لا في زاوية جديدة"


def angle_ar_from_en(text):
    """Arabic for an English unused-angle line, for rows enriched after the run wrote its JSON."""
    t = (text or "")
    low = t.lower()
    if low.startswith("cover it as "):
        frames = low[len("cover it as "):].split(":")[0]
        names = [f.strip() for f in frames.split(",") if f.strip()]
        return angle_ar(names)
    if "already covered" in low:
        return angle_ar([])
    return ""
