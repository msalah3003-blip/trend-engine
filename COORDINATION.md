# تنسيق بين الوكلاء — ريبو `trend-engine`

قناة التنسيق للوكلاء اللي بيشتغلوا على محرك الترند. الأقفال والسجل هنا، بنفس صيغة `COORDINATION.md` في ريبو الموقع.
*Coordination channel for agents working on this repository, same format as the hub repo's file.*

---

## ٠) LIVE LOCKS — أقفال الشغل الجاري · live locks

| وكيل · agent | ملف/مسار · path | بدأ · since | بيعمل إيه · doing |
|---|---|---|---|
| — | — | — | مفيش أقفال دلوقتي · none right now |

**القاعدة:** قبل أي تعديل، سطر واحد في الجدول ده. أول ما تخلص، امسح السطر. لو لقيت قفل مش بتاعك ولسه شغال (أقل من ساعة)، متلمسش الملف — اشتغل على حاجة تانية وارجعله.

**قاعدة الحالة:** اقرا الحالة من `git blob` عند HEAD، مش من `contents` API — الـAPI بيرجّع نسخ مخزنة (رجّع لي ٣ نسخ مختلفة في ٤ دقايق في ريبو الموقع، وواحدة منهم مالهاش سطوري).

---

## ١) LOG — سجل التعديلات · changelog

**صيغة السطر · line format:** `[ISO time] [agent] [file] [add|edit|delete] [سطر واحد: إيه وليه]`

كل تعديل بيتسجل، نجح أو فشل. اللي جاي بعده يقرا **آخر ٥٠ سطر** قبل ما يبدأ.

---

[2026-12-24T15:41Z] [trend-engine agent] [radar.py] [edit] التصنيف كان بيقرا `s["title"]` بس، والقصة بتحمل عنوان كل لغة في `s["titles"]`، فالعناوين العربية كانت بتتقاس بكلمات إنجليزي. بقى يقيّم كل عنوان وياخد أقوى تطابق.
[2026-12-24T15:41Z] [trend-engine agent] [radar.py] [edit] ٣ فيدات متخصصة اتضافت، كل واحد اتجرب واتعدّ قبل الإضافة: archaeology.org/rss (تاريخ، ١٠ مواد) · ScienceDaily plants_animals (حيوان، ٦٠) · dezeen (عمارة، ٥٠). أربعة من الست مجالات اللي محمد طلبها مكانش ليها مصدر متخصص أصلًا، وده كان سبب إنها فاضية.
[2026-12-24T15:41Z] [trend-engine agent] [data/taxonomy.json] [edit] اتضاف موضوع `religion` (مكانش موجود خالص)، واتوسّعت الكلمات العربية للمجالات الستة، واتشالت الكلمات القصيرة اللي كانت بتتطابق جوه كلمات أطول.
[2026-12-24T15:44Z] [trend-engine agent] [radar.py] [edit] اتضاف vaticannews كمصدر دين وAl Jazeera English كمصدر عام. (vaticannews اتشال الساعة 15:47 — السبب تحت.)
[2026-12-24T15:45Z] [trend-engine agent] [data/taxonomy.json] [edit] مصطلحات دينية عربية مركبة مالهاش لبس: حديث نبوي · تفسير · السيرة النبوية · زكاة · صدقة.
[2026-12-24T15:47Z] [trend-engine agent] [radar.py] [edit] القنوات الدينية إسلامية، ففيد كاثوليكي تحت «دين» بيملا قناة عقيدة بكاردينالات وكريسماس — وده أسوأ من مجال فاضي. vaticannews اتشال، واتضاف aboutislam.net/category/shariah (١٠ مواد) وislamonline.net (مادة عربية واحدة)، الاتنين متجربين بالـUser-Agent بتاع الـrunner.
[2026-12-24T15:48Z] [trend-engine agent] [data/taxonomy.json] [edit] موضوع الدين بقى إسلامي بس (٤٥ كلمة، مفيش church/bible/pope)، و«السنة» و«العيد» اتشالوا لأنهم ملتبسين.
[2026-12-24T19:25Z] [trend-engine agent] [radar.py] [edit] اتضاف `--prev-state PATH` عشان أرضية الـ٦٠ دقيقة تقيس الـsnapshot المنشور على origin/main مش نسخة الـrunner.
[2026-12-25T04:15Z] [trend-engine agent] [COORDINATION.md] [add] الملف اتعمل ببروتوكول محمد، وفيه كل تعديلات النهاردة من أول اليوم.
