# ÄÃ¡nh giÃ¡ output mÃ´ hÃ¬nh theo Ã½ nghÄ©a y khoa

## 1. TÃ³m táº¯t káº¿t quáº£ train model

MÃ´ hÃ¬nh Ä‘Æ°á»£c huáº¥n luyá»‡n trÃªn dá»¯ liá»‡u táº§ng Gold cá»§a pipeline.

Káº¿t quáº£ láº§n cháº¡y gáº§n nháº¥t:

```text
Sá»‘ records Gold: 813
Train records: 650
Test records: 163
Chiáº¿n lÆ°á»£c split: walk_forward_time_split
Model: Random Forest
Features sá»­ dá»¥ng: bpm, distance, HAPPY, SAD, ALERT
Accuracy: 81.60%
```

Classification report:

| NhÃ³m rá»§i ro | Precision | Recall | F1-score | Support |
| --- | ---: | ---: | ---: | ---: |
| Low Risk | 0.83 | 0.84 | 0.83 | 57 |
| Moderate Risk | 0.75 | 0.70 | 0.73 | 57 |
| High Risk | 0.87 | 0.92 | 0.89 | 49 |
| Accuracy |  |  | 0.816 | 163 |
| Macro avg | 0.82 | 0.82 | 0.82 | 163 |
| Weighted avg | 0.81 | 0.82 | 0.81 | 163 |

Feature importance:

| Feature | Importance |
| --- | ---: |
| distance | 0.657623 |
| bpm | 0.332577 |
| HAPPY | 0.009800 |
| SAD | 0.000000 |
| ALERT | 0.000000 |

Model Ä‘Ã£ Ä‘Æ°á»£c lÆ°u táº¡i:

```text
/data/models/random_forest/<model_run_id>/spark_model
```

Metrics Ä‘Ã£ Ä‘Æ°á»£c lÆ°u táº¡i:

```text
/data/models/health_risk_rf_metrics.json
```

## 2. Káº¿t luáº­n ngáº¯n gá»n

Vá» máº·t ká»¹ thuáº­t, mÃ´ hÃ¬nh cÃ³ káº¿t quáº£ khÃ¡ tá»‘t cho má»™t demo pipeline: accuracy khoáº£ng `81.60%`, F1-score macro khoáº£ng `0.82`, vÃ  Ä‘áº·c biá»‡t nháº­n diá»‡n nhÃ³m `High Risk` cÃ³ recall cao `0.92`.

Tuy nhiÃªn, vá» máº·t y khoa, káº¿t quáº£ nÃ y **khÃ´ng Ä‘Æ°á»£c xem lÃ  mÃ´ hÃ¬nh dá»± Ä‘oÃ¡n nguy cÆ¡ sá»©c khá»e tháº­t**. LÃ½ do quan trá»ng nháº¥t lÃ  nhÃ£n `Health_Risk_Level` trong dá»± Ã¡n lÃ  nhÃ£n mÃ´ phá»ng, Ä‘Æ°á»£c táº¡o tá»« logic hoáº¡t Ä‘á»™ng thá»ƒ cháº¥t, cá»¥ thá»ƒ liÃªn quan tá»›i `activity_score = steps + calories`. VÃ¬ váº­y mÃ´ hÃ¬nh Ä‘ang há»c cÃ¡ch xáº¥p xá»‰ má»™t nhÃ£n ká»¹ thuáº­t do pipeline sinh ra, khÃ´ng há»c tá»« outcome y khoa tháº­t nhÆ° bá»‡nh tim máº¡ch, nháº­p viá»‡n, rá»‘i loáº¡n giáº¥c ngá»§, stress lÃ¢m sÃ ng, biáº¿n cá»‘ sá»©c khá»e hoáº·c cháº©n Ä‘oÃ¡n cá»§a bÃ¡c sÄ©.

CÃ¡ch diá»…n Ä‘áº¡t Ä‘Ãºng khi bÃ¡o cÃ¡o:

> MÃ´ hÃ¬nh Random Forest trong Ä‘á»“ Ã¡n cÃ³ vai trÃ² minh há»a bÆ°á»›c Machine Learning trÃªn táº§ng Gold cá»§a pipeline. Má»©c rá»§i ro sá»©c khá»e lÃ  nhÃ£n mÃ´ phá»ng dá»±a trÃªn hÃ nh vi váº­n Ä‘á»™ng, khÃ´ng pháº£i káº¿t luáº­n y khoa hay cÃ´ng cá»¥ há»— trá»£ cháº©n Ä‘oÃ¡n.

## 3. Ã nghÄ©a cá»§a tá»«ng chá»‰ sá»‘ Ä‘Ã¡nh giÃ¡

### 3.1. Accuracy 81.60%

Accuracy `81.60%` nghÄ©a lÃ  trÃªn 163 records test, mÃ´ hÃ¬nh dá»± Ä‘oÃ¡n Ä‘Ãºng khoáº£ng 82% nhÃ£n `Health_Risk_Level`.

Trong bá»‘i cáº£nh demo ká»¹ thuáº­t dá»¯ liá»‡u, Ä‘Ã¢y lÃ  káº¿t quáº£ tá»‘t vÃ¬:

- Dá»¯ liá»‡u test Ä‘Æ°á»£c tÃ¡ch theo thá»i gian báº±ng `walk_forward_time_split`, khÃ´ng pháº£i random split Ä‘Æ¡n giáº£n.
- Model khÃ´ng dÃ¹ng trá»±c tiáº¿p `steps`, `calories`, `activity_score`, nÃªn Ä‘Ã£ giáº£m nguy cÆ¡ leakage rÃµ rÃ ng nháº¥t.
- CÃ¡c lá»›p Low, Moderate, High Ä‘á»u cÃ³ support tÆ°Æ¡ng Ä‘á»‘i cÃ¢n báº±ng.

NhÆ°ng trong bá»‘i cáº£nh y khoa, accuracy chÆ°a Ä‘á»§ Ä‘á»ƒ káº¿t luáº­n mÃ´ hÃ¬nh Ä‘Ã¡ng tin cáº­y vÃ¬:

- NhÃ£n khÃ´ng pháº£i outcome y khoa tháº­t.
- Dataset nhá», chá»‰ 813 records Gold táº¡i thá»i Ä‘iá»ƒm train.
- ChÆ°a cÃ³ external validation trÃªn nhÃ³m ngÆ°á»i dÃ¹ng khÃ¡c.
- ChÆ°a Ä‘Ã¡nh giÃ¡ theo tuá»•i, giá»›i, BMI hoáº·c subgroup lÃ¢m sÃ ng.
- ChÆ°a cÃ³ calibration Ä‘á»ƒ biáº¿t xÃ¡c suáº¥t dá»± Ä‘oÃ¡n cÃ³ Ä‘Ã¡ng tin hay khÃ´ng.

### 3.2. Low Risk

Káº¿t quáº£:

```text
Precision: 0.83
Recall: 0.84
F1-score: 0.83
Support: 57
```

Diá»…n giáº£i:

- Khi model dá»± Ä‘oÃ¡n má»™t record lÃ  `Low Risk`, xÃ¡c suáº¥t Ä‘Ãºng theo test set lÃ  khoáº£ng 83%.
- Trong toÃ n bá»™ cÃ¡c record tháº­t sá»± thuá»™c Low Risk, model tÃ¬m Ä‘Æ°á»£c khoáº£ng 84%.

Ã nghÄ©a y khoa tháº­n trá»ng:

- NhÃ³m Low Risk trong mÃ´ hÃ¬nh chá»§ yáº¿u pháº£n Ã¡nh má»©c hoáº¡t Ä‘á»™ng cao hÆ¡n hoáº·c pattern sinh hiá»‡u/hoáº¡t Ä‘á»™ng giá»‘ng nhÃ³m hoáº¡t Ä‘á»™ng tá»‘t.
- KhÃ´ng nÃªn hiá»ƒu lÃ  ngÆ°á»i dÃ¹ng â€œkhá»e máº¡nhâ€ hoáº·c â€œkhÃ´ng cÃ³ nguy cÆ¡ bá»‡nhâ€.
- NgÆ°á»i cÃ³ sá»‘ bÆ°á»›c/quÃ£ng Ä‘Æ°á»ng cao váº«n cÃ³ thá»ƒ cÃ³ váº¥n Ä‘á» sá»©c khá»e khÃ¡c mÃ  dá»¯ liá»‡u nÃ y khÃ´ng Ä‘o Ä‘Æ°á»£c.

### 3.3. Moderate Risk

Káº¿t quáº£:

```text
Precision: 0.75
Recall: 0.70
F1-score: 0.73
Support: 57
```

ÄÃ¢y lÃ  nhÃ³m mÃ´ hÃ¬nh dá»± Ä‘oÃ¡n yáº¿u nháº¥t trong ba nhÃ³m.

Diá»…n giáº£i:

- Khi model dá»± Ä‘oÃ¡n `Moderate Risk`, Ä‘á»™ Ä‘Ãºng khoáº£ng 75%.
- Trong cÃ¡c record tháº­t sá»± thuá»™c Moderate Risk, model chá»‰ báº¯t Ä‘Æ°á»£c khoáº£ng 70%.

Ã nghÄ©a:

- NhÃ³m trung gian thÆ°á»ng khÃ³ phÃ¢n biá»‡t hÆ¡n vÃ¬ náº±m giá»¯a Low vÃ  High.
- CÃ¡c record Moderate cÃ³ thá»ƒ cÃ³ Ä‘áº·c Ä‘iá»ƒm gáº§n giá»‘ng Low hoáº·c High.
- Äiá»u nÃ y phÃ¹ há»£p vá»›i bÃ i toÃ¡n phÃ¢n táº§ng rá»§i ro: vÃ¹ng trung gian thÆ°á»ng má» hÆ¡n hai cá»±c.

Vá» máº·t y khoa, náº¿u Ä‘Ã¢y lÃ  mÃ´ hÃ¬nh tháº­t, nhÃ³m Moderate cáº§n Ä‘Æ°á»£c xá»­ lÃ½ ráº¥t cáº©n tháº­n vÃ¬ sai lá»‡ch á»Ÿ nhÃ³m nÃ y cÃ³ thá»ƒ lÃ m ngÆ°á»i dÃ¹ng bá»‹ Ä‘Ã¡nh giÃ¡ tháº¥p hoáº·c cao hÆ¡n má»©c cáº§n thiáº¿t. NhÆ°ng trong Ä‘á»“ Ã¡n nÃ y, nhÃ³m Moderate chá»‰ nÃªn Ä‘Æ°á»£c xem lÃ  nhÃ³m hoáº¡t Ä‘á»™ng trung bÃ¬nh theo logic mÃ´ phá»ng.

### 3.4. High Risk

Káº¿t quáº£:

```text
Precision: 0.87
Recall: 0.92
F1-score: 0.89
Support: 49
```

ÄÃ¢y lÃ  nhÃ³m cÃ³ káº¿t quáº£ tá»‘t nháº¥t.

Diá»…n giáº£i:

- Khi model dá»± Ä‘oÃ¡n `High Risk`, Ä‘á»™ Ä‘Ãºng khoáº£ng 87%.
- Trong cÃ¡c record tháº­t sá»± thuá»™c High Risk, model phÃ¡t hiá»‡n Ä‘Æ°á»£c khoáº£ng 92%.

Ã nghÄ©a ká»¹ thuáº­t:

- MÃ´ hÃ¬nh nháº­n diá»‡n tá»‘t cÃ¡c record cÃ³ pattern giá»‘ng nhÃ³m hoáº¡t Ä‘á»™ng tháº¥p/rá»§i ro cao theo nhÃ£n mÃ´ phá»ng.
- Recall cao á»Ÿ nhÃ³m High Risk lÃ  tÃ­n hiá»‡u tá»‘t náº¿u má»¥c tiÃªu demo lÃ  â€œkhÃ´ng bá» sÃ³t nhÃ³m rá»§i ro caoâ€.

Ã nghÄ©a y khoa tháº­n trá»ng:

- KhÃ´ng Ä‘Æ°á»£c hiá»ƒu High Risk lÃ  nguy cÆ¡ bá»‡nh tháº­t.
- Trong há»‡ thá»‘ng hiá»‡n táº¡i, High Risk gáº§n hÆ¡n vá»›i Ã½ nghÄ©a â€œmá»©c hoáº¡t Ä‘á»™ng tháº¥p hÆ¡nâ€ hoáº·c â€œpattern dá»¯ liá»‡u giá»‘ng nhÃ³m cÃ³ activity_score tháº¥pâ€.
- Náº¿u muá»‘n biáº¿n thÃ nh cáº£nh bÃ¡o sá»©c khá»e tháº­t, cáº§n outcome lÃ¢m sÃ ng, validation y khoa vÃ  quy trÃ¬nh Ä‘Ã¡nh giÃ¡ an toÃ n.

## 4. Ã nghÄ©a y khoa cá»§a cÃ¡c feature

### 4.1. `distance` cÃ³ importance 65.76%

`distance` lÃ  feature quan trá»ng nháº¥t.

Diá»…n giáº£i:

- MÃ´ hÃ¬nh phá»¥ thuá»™c chá»§ yáº¿u vÃ o quÃ£ng Ä‘Æ°á»ng váº­n Ä‘á»™ng Ä‘á»ƒ phÃ¢n loáº¡i risk level.
- Äiá»u nÃ y há»£p lÃ½ vÃ¬ nhÃ£n mÃ´ phá»ng liÃªn quan Ä‘áº¿n má»©c hoáº¡t Ä‘á»™ng.
- NgÆ°á»i cÃ³ quÃ£ng Ä‘Æ°á»ng váº­n Ä‘á»™ng tháº¥p thÆ°á»ng dá»… bá»‹ xáº¿p vÃ o nhÃ³m rá»§i ro cao hÆ¡n trong logic hiá»‡n táº¡i.

Ã nghÄ©a y khoa:

- QuÃ£ng Ä‘Æ°á»ng váº­n Ä‘á»™ng lÃ  má»™t chá»‰ dáº¥u hÃ nh vi cÃ³ liÃªn quan Ä‘áº¿n má»©c hoáº¡t Ä‘á»™ng thá»ƒ cháº¥t.
- Hoáº¡t Ä‘á»™ng thá»ƒ cháº¥t tháº¥p cÃ³ thá»ƒ liÃªn quan Ä‘áº¿n lá»‘i sá»‘ng Ã­t váº­n Ä‘á»™ng, giáº£m tiÃªu hao nÄƒng lÆ°á»£ng hoáº·c tÃ¬nh tráº¡ng sá»©c khá»e kÃ©m hÆ¡n.
- Tuy nhiÃªn, chá»‰ riÃªng `distance` khÃ´ng Ä‘á»§ Ä‘á»ƒ káº¿t luáº­n rá»§i ro bá»‡nh. NgÆ°á»i Ã­t di chuyá»ƒn cÃ³ thá»ƒ do lá»‹ch lÃ m viá»‡c, cháº¥n thÆ°Æ¡ng táº¡m thá»i, thiáº¿t bá»‹ khÃ´ng Ä‘eo, hoáº·c dá»¯ liá»‡u thiáº¿u.

Káº¿t luáº­n:

> `distance` cÃ³ giÃ¡ trá»‹ giáº£i thÃ­ch hÃ nh vi váº­n Ä‘á»™ng, nhÆ°ng chÆ°a Ä‘á»§ giÃ¡ trá»‹ cháº©n Ä‘oÃ¡n y khoa.

### 4.2. `bpm` cÃ³ importance 33.26%

`bpm` lÃ  feature quan trá»ng thá»© hai.

Diá»…n giáº£i:

- MÃ´ hÃ¬nh dÃ¹ng nhá»‹p tim Ä‘á»ƒ há»— trá»£ phÃ¢n biá»‡t cÃ¡c nhÃ³m risk level.
- Nhá»‹p tim cÃ³ thá»ƒ pháº£n Ã¡nh má»©c gáº¯ng sá»©c, tráº¡ng thÃ¡i sinh lÃ½ hoáº·c pháº£n á»©ng cÆ¡ thá»ƒ khi váº­n Ä‘á»™ng.

Ã nghÄ©a y khoa:

- Nhá»‹p tim lÃ  tÃ­n hiá»‡u sinh lÃ½ quan trá»ng.
- BPM cao hoáº·c tháº¥p báº¥t thÆ°á»ng cÃ³ thá»ƒ Ä‘Ã¡ng chÃº Ã½ trong má»™t sá»‘ bá»‘i cáº£nh.
- NhÆ°ng BPM theo tá»«ng record Ä‘Æ¡n láº» khÃ´ng Ä‘á»§ Ä‘á»ƒ Ä‘Ã¡nh giÃ¡ bá»‡nh lÃ½ náº¿u khÃ´ng cÃ³ bá»‘i cáº£nh: tuá»•i, giá»›i, nghá»‰/ngá»§/váº­n Ä‘á»™ng, thuá»‘c, bá»‡nh ná»n, tráº¡ng thÃ¡i stress, cháº¥t lÆ°á»£ng sensor.

Káº¿t luáº­n:

> `bpm` giÃºp mÃ´ hÃ¬nh cÃ³ thÃªm tÃ­n hiá»‡u sinh lÃ½, nhÆ°ng khÃ´ng nÃªn dÃ¹ng riÃªng Ä‘á»ƒ káº¿t luáº­n rá»§i ro sá»©c khá»e.

### 4.3. `HAPPY` cÃ³ importance 0.98%

`HAPPY` cÃ³ Ä‘Ã³ng gÃ³p ráº¥t nhá».

Diá»…n giáº£i:

- Tráº¡ng thÃ¡i cáº£m xÃºc `HAPPY` gáº§n nhÆ° khÃ´ng áº£nh hÆ°á»Ÿng nhiá»u Ä‘áº¿n quyáº¿t Ä‘á»‹nh cá»§a mÃ´ hÃ¬nh.
- CÃ³ thá»ƒ do dá»¯ liá»‡u cáº£m xÃºc thÆ°a, thiáº¿u hoáº·c khÃ´ng liÃªn quan máº¡nh Ä‘áº¿n nhÃ£n mÃ´ phá»ng.

Ã nghÄ©a y khoa:

- Cáº£m xÃºc cÃ³ thá»ƒ liÃªn quan Ä‘áº¿n sá»©c khá»e tinh tháº§n, stress vÃ  hÃ nh vi váº­n Ä‘á»™ng.
- NhÆ°ng trong model hiá»‡n táº¡i, biáº¿n nÃ y chÆ°a cÃ³ vai trÃ² Ä‘Ã¡ng ká»ƒ.

Káº¿t luáº­n:

> `HAPPY` hiá»‡n chá»‰ lÃ  tÃ­n hiá»‡u phá»¥, chÆ°a cÃ³ giÃ¡ trá»‹ diá»…n giáº£i máº¡nh.

### 4.4. `SAD` vÃ  `ALERT` cÃ³ importance 0%

Hai feature nÃ y khÃ´ng Ä‘Ã³ng gÃ³p vÃ o model trong láº§n train hiá»‡n táº¡i.

NguyÃªn nhÃ¢n cÃ³ thá»ƒ:

- Dá»¯ liá»‡u hai cá»™t nÃ y quÃ¡ Ã­t biáº¿n thiÃªn.
- Nhiá»u giÃ¡ trá»‹ thiáº¿u hoáº·c toÃ n 0 sau xá»­ lÃ½.
- KhÃ´ng cÃ³ quan há»‡ Ä‘Ã¡ng ká»ƒ vá»›i nhÃ£n mÃ´ phá»ng.
- Random Forest khÃ´ng cáº§n dÃ¹ng Ä‘áº¿n chÃºng vÃ¬ `distance` vÃ  `bpm` Ä‘Ã£ giáº£i thÃ­ch pháº§n lá»›n nhÃ£n.

Ã nghÄ©a y khoa:

- KhÃ´ng nÃªn káº¿t luáº­n ráº±ng buá»“n bÃ£ hoáº·c alert khÃ´ng liÃªn quan Ä‘áº¿n sá»©c khá»e.
- Chá»‰ cÃ³ thá»ƒ nÃ³i ráº±ng trong dataset hiá»‡n táº¡i vÃ  cÃ¡ch táº¡o nhÃ£n hiá»‡n táº¡i, hai biáº¿n nÃ y khÃ´ng giÃºp mÃ´ hÃ¬nh phÃ¢n loáº¡i risk level.

## 5. ÄÃ¡nh giÃ¡ vá» chiáº¿n lÆ°á»£c walk-forward

Model hiá»‡n dÃ¹ng `walk_forward_time_split`.

Ã nghÄ©a:

- Dá»¯ liá»‡u cÅ© hÆ¡n Ä‘Æ°á»£c dÃ¹ng Ä‘á»ƒ train.
- Dá»¯ liá»‡u má»›i hÆ¡n Ä‘Æ°á»£c dÃ¹ng Ä‘á»ƒ test.
- CÃ¡ch nÃ y giá»‘ng tÃ¬nh huá»‘ng thá»±c táº¿ hÆ¡n random split, vÃ¬ trong thá»±c táº¿ ta thÆ°á»ng dÃ¹ng dá»¯ liá»‡u quÃ¡ khá»© Ä‘á»ƒ dá»± Ä‘oÃ¡n dá»¯ liá»‡u tÆ°Æ¡ng lai.

Æ¯u Ä‘iá»ƒm:

- Giáº£m rá»§i ro Ä‘Ã¡nh giÃ¡ quÃ¡ láº¡c quan do trá»™n ngáº«u nhiÃªn dá»¯ liá»‡u cÃ¹ng thá»i Ä‘iá»ƒm.
- PhÃ¹ há»£p hÆ¡n vá»›i dá»¯ liá»‡u theo thá»i gian.
- Tá»‘t hÆ¡n cho demo streaming/healthcare pipeline.

Háº¡n cháº¿:

- Náº¿u dá»¯ liá»‡u theo thá»i gian bá»‹ lá»‡ch phÃ¢n phá»‘i, káº¿t quáº£ cÃ³ thá»ƒ thay Ä‘á»•i máº¡nh.
- Náº¿u cÃ¹ng má»™t user xuáº¥t hiá»‡n cáº£ train vÃ  test, model váº«n cÃ³ thá»ƒ há»c pattern cÃ¡ nhÃ¢n.
- ChÆ°a pháº£i validation lÃ¢m sÃ ng Ä‘á»™c láº­p.

Káº¿t luáº­n:

> Viá»‡c chuyá»ƒn sang walk-forward lÃ  cáº£i tiáº¿n Ä‘Ãºng hÆ°á»›ng vÃ  lÃ m káº¿t quáº£ Ä‘Ã¡ng tin hÆ¡n vá» máº·t Ä‘Ã¡nh giÃ¡ ká»¹ thuáº­t, nhÆ°ng váº«n chÆ°a Ä‘á»§ Ä‘á»ƒ chá»©ng minh giÃ¡ trá»‹ y khoa.

## 6. Nhá»¯ng gÃ¬ mÃ´ hÃ¬nh Ä‘ang thá»±c sá»± há»c

MÃ´ hÃ¬nh khÃ´ng há»c â€œbá»‡nhâ€ hay â€œnguy cÆ¡ lÃ¢m sÃ ngâ€.

MÃ´ hÃ¬nh Ä‘ang há»c quan há»‡ giá»¯a:

```text
bpm, distance, HAPPY, SAD, ALERT
```

vÃ  nhÃ£n:

```text
Health_Risk_Level
```

Trong Ä‘Ã³ `Health_Risk_Level` lÃ  nhÃ£n mÃ´ phá»ng Ä‘Æ°á»£c táº¡o tá»« logic hoáº¡t Ä‘á»™ng trong táº§ng Gold.

NÃ³i cÃ¡ch khÃ¡c:

- Náº¿u `distance` tháº¥p vÃ  pattern BPM phÃ¹ há»£p, model dá»… dá»± Ä‘oÃ¡n High Risk.
- Náº¿u `distance` cao hÆ¡n, model dá»… dá»± Ä‘oÃ¡n Low Risk.
- CÃ¡c biáº¿n cáº£m xÃºc hiá»‡n gáº§n nhÆ° khÃ´ng áº£nh hÆ°á»Ÿng.

CÃ¡ch gá»i chÃ­nh xÃ¡c hÆ¡n:

```text
Activity-based simulated risk classification
```

KhÃ´ng nÃªn gá»i lÃ :

```text
Medical risk diagnosis
Clinical health risk prediction
Disease risk prediction
```

## 7. Rá»§i ro náº¿u diá»…n giáº£i quÃ¡ má»©c

Náº¿u trÃ¬nh bÃ y model nhÆ° má»™t mÃ´ hÃ¬nh y khoa tháº­t, sáº½ cÃ³ cÃ¡c rá»§i ro:

- NgÆ°á»i nghe hiá»ƒu nháº§m High Risk lÃ  nguy cÆ¡ máº¯c bá»‡nh tháº­t.
- Accuracy 81.60% bá»‹ hiá»ƒu lÃ  Ä‘á»™ chÃ­nh xÃ¡c cháº©n Ä‘oÃ¡n.
- Feature importance cá»§a `distance` bá»‹ diá»…n giáº£i thÃ nh báº±ng chá»©ng y khoa.
- Bá» qua bias do dá»¯ liá»‡u chá»‰ gá»“m má»™t nhÃ³m user vÃ  má»™t giai Ä‘oáº¡n nháº¥t Ä‘á»‹nh.
- Bá» qua lá»—i sensor, thiáº¿u dá»¯ liá»‡u, hÃ nh vi Ä‘eo thiáº¿t bá»‹ vÃ  ngá»¯ cáº£nh hoáº¡t Ä‘á»™ng.

Do Ä‘Ã³, khi báº£o vá»‡ Ä‘á»“ Ã¡n nÃªn nháº¥n máº¡nh:

> Má»¥c tiÃªu cá»§a model lÃ  minh há»a cÃ¡ch táº§ng Gold cÃ³ thá»ƒ Ä‘Æ°á»£c dÃ¹ng cho machine learning trong má»™t pipeline Big Data, khÃ´ng pháº£i táº¡o ra cÃ´ng cá»¥ y táº¿ dÃ¹ng trong thá»±c hÃ nh lÃ¢m sÃ ng.

## 8. Náº¿u muá»‘n cÃ³ Ã½ nghÄ©a y khoa tháº­t cáº§n bá»• sung gÃ¬?

Äá»ƒ mÃ´ hÃ¬nh cÃ³ thá»ƒ tiáº¿n gáº§n hÆ¡n tá»›i Ã½ nghÄ©a y khoa, cáº§n:

### 8.1. NhÃ£n y khoa tháº­t

Cáº§n outcome rÃµ rÃ ng, vÃ­ dá»¥:

- Cháº©n Ä‘oÃ¡n bá»‡nh.
- Biáº¿n cá»‘ tim máº¡ch.
- Rá»‘i loáº¡n giáº¥c ngá»§.
- Stress lÃ¢m sÃ ng.
- Nguy cÆ¡ nháº­p viá»‡n.
- Äiá»ƒm Ä‘Ã¡nh giÃ¡ sá»©c khá»e tá»« chuyÃªn gia.

NhÃ£n pháº£i Ä‘Æ°á»£c Ä‘á»‹nh nghÄ©a bá»Ÿi tiÃªu chuáº©n y khoa hoáº·c chuyÃªn gia, khÃ´ng nÃªn chá»‰ tá»± sinh tá»« `steps + calories`.

### 8.2. Feature lÃ¢m sÃ ng Ä‘áº§y Ä‘á»§ hÆ¡n

Cáº§n thÃªm:

- Tuá»•i.
- Giá»›i.
- BMI chuáº©n hÃ³a.
- Resting heart rate.
- Sleep duration.
- Heart rate variability náº¿u cÃ³.
- Tiá»n sá»­ bá»‡nh.
- Thuá»‘c Ä‘ang dÃ¹ng.
- Bá»‘i cáº£nh váº­n Ä‘á»™ng/nghá»‰ ngÆ¡i.
- Cháº¥t lÆ°á»£ng vÃ  Ä‘á»™ Ä‘áº§y Ä‘á»§ dá»¯ liá»‡u sensor.

### 8.3. Validation nghiÃªm ngáº·t

Cáº§n:

- External validation trÃªn nhÃ³m user khÃ¡c.
- Cross-validation theo user, trÃ¡nh cÃ¹ng user xuáº¥t hiá»‡n cáº£ train vÃ  test náº¿u má»¥c tiÃªu lÃ  tá»•ng quÃ¡t hÃ³a sang ngÆ°á»i má»›i.
- Calibration curve.
- Confusion matrix.
- Sensitivity/specificity.
- PhÃ¢n tÃ­ch subgroup theo tuá»•i, giá»›i, BMI.
- ÄÃ¡nh giÃ¡ bias vÃ  fairness.

### 8.4. Quy trÃ¬nh an toÃ n vÃ  minh báº¡ch

Theo cÃ¡c nguyÃªn táº¯c quáº£n trá»‹ AI trong y táº¿, cáº§n chÃº Ã½:

- Minh báº¡ch vá» dá»¯ liá»‡u, mÃ´ hÃ¬nh vÃ  má»¥c Ä‘Ã­ch sá»­ dá»¥ng.
- Quáº£n lÃ½ rá»§i ro.
- Kiá»ƒm Ä‘á»‹nh phÃ¢n tÃ­ch vÃ  kiá»ƒm Ä‘á»‹nh lÃ¢m sÃ ng.
- Theo dÃµi hiá»‡u nÄƒng sau triá»ƒn khai.
- Báº£o vá»‡ quyá»n riÃªng tÆ° vÃ  giáº£m bias.

## 9. CÃ¡ch trÃ¬nh bÃ y trong bÃ¡o cÃ¡o/báº£o vá»‡

NÃªn nÃ³i:

> MÃ´ hÃ¬nh Random Forest Ä‘áº¡t accuracy 81.60% trÃªn táº­p test theo thá»i gian. Káº¿t quáº£ cho tháº¥y táº§ng Gold Ä‘á»§ cáº¥u trÃºc Ä‘á»ƒ huáº¥n luyá»‡n má»™t mÃ´ hÃ¬nh phÃ¢n loáº¡i risk level mÃ´ phá»ng. Feature quan trá»ng nháº¥t lÃ  distance, tiáº¿p theo lÃ  bpm, cho tháº¥y mÃ´ hÃ¬nh chá»§ yáº¿u dá»±a vÃ o tÃ­n hiá»‡u váº­n Ä‘á»™ng vÃ  nhá»‹p tim. Tuy nhiÃªn, Health_Risk_Level lÃ  nhÃ£n mÃ´ phá»ng tá»« activity_score, nÃªn káº¿t quáº£ khÃ´ng Ä‘áº¡i diá»‡n cho cháº©n Ä‘oÃ¡n hoáº·c nguy cÆ¡ y khoa tháº­t.

KhÃ´ng nÃªn nÃ³i:

> MÃ´ hÃ¬nh dá»± Ä‘oÃ¡n chÃ­nh xÃ¡c 81.60% nguy cÆ¡ sá»©c khá»e tháº­t cá»§a ngÆ°á»i dÃ¹ng.

NÃªn dÃ¹ng cá»¥m:

- `má»©c rá»§i ro mÃ´ phá»ng`
- `risk level dá»±a trÃªn hoáº¡t Ä‘á»™ng`
- `phÃ¢n loáº¡i hÃ nh vi sá»©c khá»e`
- `demo machine learning trÃªn dá»¯ liá»‡u Gold`

TrÃ¡nh dÃ¹ng cá»¥m:

- `cháº©n Ä‘oÃ¡n bá»‡nh`
- `dá»± Ä‘oÃ¡n bá»‡nh`
- `káº¿t luáº­n sá»©c khá»e`
- `cáº£nh bÃ¡o y táº¿ chÃ­nh thá»©c`

## 10. ÄÃ¡nh giÃ¡ cuá»‘i cÃ¹ng

MÃ´ hÃ¬nh hiá»‡n táº¡i cÃ³ giÃ¡ trá»‹ tá»‘t trong pháº¡m vi Ä‘á»“ Ã¡n ká»¹ thuáº­t dá»¯ liá»‡u:

- Chá»©ng minh dá»¯ liá»‡u tá»« Kafka/Spark/Gold cÃ³ thá»ƒ dÃ¹ng Ä‘á»ƒ train ML.
- DÃ¹ng walk-forward split há»£p lÃ½ hÆ¡n random split cho dá»¯ liá»‡u thá»i gian.
- KhÃ´ng dÃ¹ng trá»±c tiáº¿p `activity_score`, giáº£m leakage rÃµ rÃ ng.
- Káº¿t quáº£ High Risk cÃ³ recall cao, phÃ¹ há»£p má»¥c tiÃªu demo phÃ¡t hiá»‡n nhÃ³m hoáº¡t Ä‘á»™ng tháº¥p.
- Feature importance dá»… giáº£i thÃ­ch: `distance` vÃ  `bpm` lÃ  hai tÃ­n hiá»‡u chÃ­nh.

NhÆ°ng mÃ´ hÃ¬nh chÆ°a cÃ³ giÃ¡ trá»‹ y khoa Ä‘á»™c láº­p:

- NhÃ£n lÃ  mÃ´ phá»ng.
- KhÃ´ng cÃ³ ground truth lÃ¢m sÃ ng.
- Dataset nhá».
- ChÆ°a external validation.
- ChÆ°a phÃ¢n tÃ­ch bias/subgroup.
- ChÆ°a Ä‘Æ°á»£c kiá»ƒm Ä‘á»‹nh theo chuáº©n pháº§n má»m y táº¿.

Káº¿t luáº­n nÃªn dÃ¹ng:

> ÄÃ¢y lÃ  mÃ´ hÃ¬nh phÃ¢n loáº¡i risk level mÃ´ phá»ng dá»±a trÃªn dá»¯ liá»‡u váº­n Ä‘á»™ng vÃ  nhá»‹p tim, phá»¥c vá»¥ minh há»a Machine Learning trong pipeline Big Data Healthcare. MÃ´ hÃ¬nh chÆ°a pháº£i cÃ´ng cá»¥ y khoa vÃ  khÃ´ng Ä‘Æ°á»£c dÃ¹ng Ä‘á»ƒ cháº©n Ä‘oÃ¡n hay tÆ° váº¥n sá»©c khá»e.

## 11. Nguá»“n tham kháº£o

- WHO, *Ethics and governance of artificial intelligence for health*: https://www.who.int/publications/i/item/9789240029200
- WHO, *Health Ethics & Governance: Big data and artificial intelligence*: https://www.who.int/teams/health-ethics-governance/emerging-technologies/big-data-and-artificial-intelligence
- FDA, *Artificial Intelligence in Software as a Medical Device*: https://www.fda.gov/medical-devices/software-medical-device-samd/artificial-intelligence-software-medical-device
- FDA, *Transparency for Machine Learning-Enabled Medical Devices: Guiding Principles*: https://www.fda.gov/medical-devices/software-medical-device-samd/transparency-machine-learning-enabled-medical-devices-guiding-principles

