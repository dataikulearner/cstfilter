# RiskFlow — Perimeters scope_a (CST / non-CST) and scope_b (Watchlist)

Dec 11, 2026

# Phần 1 — Tiếng Việt

## 1. Bối cảnh và nguyên tắc chung

Hai yêu cầu của khách hàng được giải quyết bằng **cùng một cơ chế**: perimeter. scope_a (business owner) cần tách dữ liệu thành CST / non-CST; scope_b (business owner) cần thêm perimeter Watchlist. Không thay đổi core, không thêm recipe.

**Perimeter là gì.** Một perimeter là một tập con các dòng của một scope, được tính thành một **run riêng**, có mã `id_set_parameters_clone` riêng (ví dụ `riskflow_scope_b_latest_watchlist`). Từ SP\_agg đến dashboard, mỗi run được xử lý độc lập: lịch sử riêng, ngưỡng riêng, bất thường riêng. Trên dashboard, cột `perimeters_list` cho biết dòng thuộc perimeter nào.

**Nguyên tắc thiết kế chung**

- **Khai báo trong params, không viết trong code.** Điều kiện lọc nằm trong file `riskflow_params.json`. Khách hàng đổi điều kiện thì chỉ sửa file, không cần deploy code.
- **Lọc trên giá trị thô.** Điều kiện được áp ngay sau khi đọc partition nguồn, trước mọi bước làm sạch (trim, chuyển chuỗi rỗng thành NULL). Nhờ vậy điều kiện nhìn thấy đúng giá trị mà khách hàng đã viết điều kiện cho nó.
- **Fail-fast.** Cấu hình sai, cột thiếu hoặc điều kiện không parse được sẽ dừng ngay, báo rõ tên filter, trước khi tính bất cứ thứ gì.
- **Không ảnh hưởng các scope khác.** Mỗi scope có danh sách perimeter riêng; scope không khai báo perimeter mới thì chạy y như trước.

## 2. scope_a — perimeter CST / non-CST

scope_a không còn run trên tất cả các dòng: mỗi version giờ chạy đúng hai run, CST và non-CST. Hai run này chia partition thành hai phần không trùng nhau và không bỏ sót dòng nào. Trên dashboard, `perimeters_list` của scope_a luôn là `CST` hoặc `non-CST`, không bao giờ NULL.

**Yêu cầu (business owner scope_a, xác nhận ngày 04/12/2026)**

- CST = các dòng thỏa **cả năm** filter nghiệp vụ \_FILTER\_1..5 (substitution, classe d'exposition / sous-type de risque, transfert de risque, titrisation / CVA / EQ, fichier <risk file>).
- non-CST = tất cả các dòng còn lại.
- CST chỉ chứa sous-type SR\_CC và SR\_AAR. Giữ nguyên cả năm filter để logic luôn khớp với định nghĩa của business owner scope_a.

**Cách tiếp cận**

| Quyết định | Lý do |
| --- | --- |
| CST và non-CST là hai **perimeter chạy thành run riêng**, cùng cơ chế với scope_b Sain / Douteux | Focus model, anomalies và display đã xử lý được nhiều run trong một scope, nên không phải sửa các bước sau |
| Điều kiện viết bằng **Spark SQL trên giá trị thô** | Filter dùng những cột không nằm trong column registry, và so sánh mã gốc (`' 1'` khác `'1'`) |
| non-CST = **phần bù chính xác** của CST (`complement_of`) | Điều kiện trả về NULL được tính là FALSE, nên dòng đó rơi vào non-CST: CST + non-CST luôn bằng toàn bộ partition |
| scope_a đặt `all_lines: false` | Không còn run thứ ba trên tất cả các dòng |

**Run id trước và sau**

|  | Trước | Sau |
| --- | --- | --- |
| scope_a v2x1 | `riskflow_scope_a_v2x1` | `riskflow_scope_a_v2x1_cst`, `riskflow_scope_a_v2x1_non_cst` |
| scope_a v3x1 | `riskflow_scope_a_v3x1` | `riskflow_scope_a_v3x1_cst`, `riskflow_scope_a_v3x1_non_cst` |
| scope_b | `latest`, `latest_sain`, `latest_douteux` | không đổi |

**Chi phí:** mỗi partition scope_a được đọc hai lần (một cho CST, một cho non-CST), nên thời gian SP\_agg của scope_a tăng khoảng gấp đôi.

## 3. scope_b — perimeter Watchlist

scope_b có thêm perimeter thứ tư là Watchlist, bên cạnh all lines, Sain và Douteux. Perimeter này chạy thành run `riskflow_scope_b_latest_watchlist`, và `perimeters_list` có thêm giá trị `Watchlist`.

**Yêu cầu (business owner scope_b, điểm B1 trong email)**

- Watchlist = các counterparty có `IND_CLIENT_SOUS_SURV_XBTX = "1"`.
- Trường này không có trong `facility_lines` mà nằm ở bảng `counterparty_reference`, nên phải join hai bảng trên `ID_TIERS`.

**Phần mới: reference join**

Perimeter Watchlist dùng lại cơ chế filter trên giá trị thô của CST. Phần thêm vào là một bước **join với bảng tham chiếu**, khai báo ngay trong perimeter và chạy trước bước lọc. Chỉ run Watchlist đọc bảng `counterparty_reference`; các run scope_b khác và scope_a không bị ảnh hưởng.

| Quy tắc của join | Lý do |
| --- | --- |
| Đọc partition **cùng quý, cùng version** với partition nguồn (ví dụ `2026q2\|v3x1` với `2026q2\|v3x1`) | Mỗi quý trong lịch sử dùng watchlist của chính quý đó. Thiếu partition thì run báo lỗi, không lấy tạm quý khác |
| **Left join** trên `id_tiers` đã trim | Số dòng không bao giờ thay đổi. Dòng không có counterparty hoặc không tìm thấy thì không thuộc Watchlist |
| **Kiểm tra `id_tiers` duy nhất** trong partition tham chiếu, ở mỗi lần chạy | Một `id_tiers` trùng sẽ nhân đôi dòng và EAD. Nếu SCOPE_B xác nhận trùng là bình thường, có tuỳ chọn giữ một dòng cho mỗi counterparty |
| So sánh `= '1'` theo kiểu null-safe | Trường là chuỗi, giá trị `'0'`, `'1'`, NULL; NULL không thuộc Watchlist |

**Kiểm tra dữ liệu ban đầu:** `counterparty_reference` có 76 partition `dt_closing|uds_version`, giống `facility_lines`. Khoảng 2,48 triệu dòng có cờ `'1'` trên toàn bảng. Một dataset DSS mới `counterparty_reference` đã được tạo để đọc bảng này.

**Cái chung với scope_a:** cả hai dùng cùng bước lọc trên giá trị thô. Phần join là một tính năng chung, dùng lại được cho bất kỳ perimeter nào cần một cột từ bảng khác.

## 4. Kiểm thử, triển khai và tác động

Code nằm trong hai file library (`params.py`, `pre_processing.py`) cùng file params. Không sửa core; recipe chỉ sửa một lần cho CST, Watchlist không cần sửa.

**Kiểm thử, theo ba tầng**

| Tầng | Nội dung kiểm tra | scope_a CST | scope_b Watchlist |
| --- | --- | --- | --- |
| Test thuần (chạy ở bất cứ đâu) | Cấu hình hợp lệ, run id, nhãn, các scope khác không đổi; chính filter của business owner scope_a chạy trên 12 dòng mẫu | 24 test OK | 7 test OK |
| Test Spark (trên DSS) | Bước lọc, phần bù, join không làm thay đổi số dòng, key trùng thì báo lỗi, dòng không khớp | 16 test | 7 test |
| Dữ liệu thật (notebook) | Số dòng và EAD sau từng filter; CST + non-CST = partition; độ phủ của join; số counterparty Watchlist | Đã chạy | Trước khi build |

**Các bước triển khai (DEV trước, rồi PROD)**

1. Backup library, file params và code recipe; chụp snapshot SP\_agg của scope liên quan.
2. Cập nhật library, chạy test.
3. Thêm perimeter vào file params.
4. Chạy notebook kiểm tra trên dữ liệu thật, gửi số liệu cho khách hàng xác nhận.
5. Build lại scope liên quan: SP\_agg và SP\_toplines\_cumul cho toàn bộ lịch sử, rồi focus model, anomalies và display cho `period_run` hiện tại.
6. Đối chiếu: với scope_a, CST + non-CST phải bằng SP\_agg cũ, theo từng segment; các run không liên quan phải giữ nguyên.
7. Dashboard: dashboard developer thêm giá trị mới vào bộ chọn perimeter.

**Trạng thái hiện tại:** scope_a CST / non-CST đã chạy, `perimeters_list` của scope_a có `CST` và `non-CST`. Watchlist đã code xong và test thuần OK, đang chờ test Spark, notebook và build scope_b.

**Điểm còn mở**

- Các partition display của những `period_run` cũ không có perimeter mới: cần thống nhất với dashboard developer giữa build lại hay lọc trên Tableau.
- Watchlist: cần business owner scope_b xác nhận số dòng, số counterparty và EAD trước khi lên PROD.

# Partie 2 — Français

## 1. Contexte et principes communs

Les deux demandes client sont traitées avec **un seul et même mécanisme** : le périmètre. scope_a (business owner) demande une séparation CST / non-CST ; scope_b (business owner) demande un périmètre Watchlist supplémentaire. Aucune modification du cœur, aucune recette ajoutée.

**Qu'est-ce qu'un périmètre ?** Un périmètre est un sous-ensemble des lignes d'un scope, calculé comme un **run à part entière**, avec son propre `id_set_parameters_clone` (par exemple `riskflow_scope_b_latest_watchlist`). De SP\_agg jusqu'au dashboard, chaque run est traité de façon indépendante : historique propre, seuils propres, anomalies propres. Sur le dashboard, la colonne `perimeters_list` indique le périmètre de chaque ligne.

**Principes de conception communs**

- **Déclaré dans les paramètres, pas dans le code.** Les conditions de filtrage sont dans `riskflow_params.json`. Si le client change une condition, on modifie le fichier, sans redéployer de code.
- **Filtrage sur les valeurs brutes.** Les conditions s'appliquent juste après la lecture de la partition source, avant tout nettoyage (trim, chaînes vides converties en NULL). Elles voient donc exactement les valeurs pour lesquelles le client les a écrites.
- **Fail-fast.** Une configuration invalide, une colonne absente ou une condition non interprétable arrête le traitement immédiatement, avec le nom du filtre en cause, avant tout calcul.
- **Aucun impact sur les autres scopes.** Chaque scope a sa propre liste de périmètres ; un scope sans nouveau périmètre tourne exactement comme avant.

## 2. scope_a — périmètres CST / non-CST

scope_a n'a plus de run sur toutes les lignes : chaque version produit exactement deux runs, CST et non-CST. Ces deux runs découpent la partition en deux parties disjointes, sans perte de ligne. Sur le dashboard, `perimeters_list` vaut toujours `CST` ou `non-CST` pour scope_a, jamais NULL.

**Besoin (business owner scope_a, confirmé le 04/12/2026)**

- CST = lignes qui satisfont **les cinq** filtres métier \_FILTER\_1..5 (substitution, classe d'exposition / sous-type de risque, transfert de risque, titrisation / CVA / EQ, fichier <risk file>).
- non-CST = toutes les autres lignes.
- Le CST ne contient que les sous-types SR\_CC et SR\_AAR. Les cinq filtres sont conservés tels quels pour rester fidèles à la définition du business owner scope_a.

**Approche**

| Décision | Justification |
| --- | --- |
| CST et non-CST sont deux **périmètres calculés comme des runs séparés**, même mécanisme que Sain / Douteux sur scope_b | Focus model, anomalies et display gèrent déjà plusieurs runs par scope : aucune étape aval à modifier |
| Conditions écrites en **Spark SQL sur les valeurs brutes** | Les filtres utilisent des colonnes hors registre de colonnes et comparent des codes d'origine (`' 1'` différent de `'1'`) |
| non-CST = **complément exact** du CST (`complement_of`) | Une condition évaluée à NULL compte comme FAUX, la ligne va donc en non-CST : CST + non-CST = toujours la partition complète |
| scope_a passe à `all_lines: false` | Plus de troisième run sur toutes les lignes |

**Identifiants de run, avant et après**

|  | Avant | Après |
| --- | --- | --- |
| scope_a v2x1 | `riskflow_scope_a_v2x1` | `riskflow_scope_a_v2x1_cst`, `riskflow_scope_a_v2x1_non_cst` |
| scope_a v3x1 | `riskflow_scope_a_v3x1` | `riskflow_scope_a_v3x1_cst`, `riskflow_scope_a_v3x1_non_cst` |
| scope_b | `latest`, `latest_sain`, `latest_douteux` | inchangé |

**Coût :** chaque partition scope_a est lue deux fois (une pour CST, une pour non-CST) ; le temps de SP\_agg sur scope_a double à peu près.

## 3. scope_b — périmètre Watchlist

scope_b reçoit un quatrième périmètre, Watchlist, à côté de toutes lignes, Sain et Douteux. Il tourne comme le run `riskflow_scope_b_latest_watchlist`, et `perimeters_list` prend la nouvelle valeur `Watchlist`.

**Besoin (business owner scope_b, point B1 du mail)**

- Watchlist = contreparties avec `IND_CLIENT_SOUS_SURV_XBTX = "1"`.
- Ce champ n'est pas dans `facility_lines` mais dans `counterparty_reference` : il faut joindre les deux tables sur `ID_TIERS`.

**Nouveauté : la jointure de référence**

Le périmètre Watchlist réutilise le filtrage sur valeurs brutes du CST. Ce qui s'ajoute est une **jointure avec une table de référence**, déclarée dans le périmètre lui-même et exécutée avant le filtrage. Seul le run Watchlist lit `counterparty_reference` ; les autres runs scope_b et scope_a ne sont pas touchés.

| Règle de la jointure | Justification |
| --- | --- |
| Lecture de la partition **même trimestre, même version** que la partition source (par exemple `2026q2\|v3x1` avec `2026q2\|v3x1`) | Chaque trimestre de l'historique utilise la watchlist de ce trimestre. Partition absente : le run échoue, pas de substitution par un autre trimestre |
| **Jointure gauche** sur `id_tiers` trimé | Le nombre de lignes ne change jamais. Une ligne sans contrepartie ou non trouvée n'est pas en Watchlist |
| **Contrôle d'unicité de `id_tiers`** dans la partition de référence, à chaque exécution | Un `id_tiers` en double doublerait les lignes et l'EAD. Si SCOPE_B confirme que les doublons sont normaux, une option garde une ligne par contrepartie |
| Comparaison `= '1'` null-safe | Champ texte, valeurs `'0'`, `'1'`, NULL ; NULL n'est pas en Watchlist |

**Premier contrôle des données :** `counterparty_reference` compte 76 partitions `dt_closing|uds_version`, comme `facility_lines`. Environ 2,48 millions de lignes portent l'indicateur `'1'` sur l'ensemble de la table. Un nouveau dataset DSS `counterparty_reference` a été créé pour lire cette table.

**Point commun avec scope_a :** les deux utilisent la même étape de filtrage sur valeurs brutes. La jointure est une fonctionnalité générique, réutilisable par tout périmètre qui a besoin d'une colonne d'une autre table.

## 4. Tests, déploiement et impacts

Le code tient dans deux fichiers de la library (`params.py`, `pre_processing.py`) plus le fichier de paramètres. Le cœur n'est pas modifié ; les recettes ont été ajustées une seule fois pour le CST, la Watchlist n'en demande aucune.

**Tests, sur trois niveaux**

| Niveau | Ce qui est vérifié | scope_a CST | scope_b Watchlist |
| --- | --- | --- | --- |
| Tests purs (exécutables partout) | Configuration valide, identifiants de run, libellés, autres scopes inchangés ; les filtres du business owner scope_a eux-mêmes exécutés sur 12 lignes types | 24 tests OK | 7 tests OK |
| Tests Spark (sur DSS) | Filtrage, complément, jointure sans changement du nombre de lignes, erreur sur clé en double, lignes non trouvées | 16 tests | 7 tests |
| Données réelles (notebooks) | Lignes et EAD après chaque filtre ; CST + non-CST = partition ; couverture de la jointure ; nombre de contreparties Watchlist | Exécuté | Avant le build |

**Étapes de déploiement (DEV d'abord, puis PROD)**

1. Sauvegarder la library, le fichier de paramètres et le code des recettes ; prendre un snapshot du SP\_agg du scope concerné.
2. Mettre à jour la library, lancer les tests.
3. Ajouter le périmètre dans le fichier de paramètres.
4. Lancer le notebook de contrôle sur les données réelles, envoyer les chiffres au client pour validation.
5. Reconstruire le scope concerné : SP\_agg et SP\_toplines\_cumul sur tout l'historique, puis focus model, anomalies et display pour le `period_run` courant.
6. Réconcilier : pour scope_a, CST + non-CST doit égaler l'ancien SP\_agg, segment par segment ; les runs non concernés doivent être identiques.
7. Dashboard : le développeur du dashboard ajoute les nouvelles valeurs au sélecteur de périmètre.

**État actuel :** scope_a CST / non-CST tourne, `perimeters_list` de scope_a contient `CST` et `non-CST`. La Watchlist est codée et ses tests purs passent ; restent les tests Spark, le notebook et le build scope_b.

**Points ouverts**

- Les partitions display des anciens `period_run` ne contiennent pas les nouveaux périmètres : à décider avec le développeur du dashboard entre reconstruction et filtrage dans Tableau.
- Watchlist : validation par le business owner scope_b du nombre de lignes, de contreparties et de l'EAD avant la mise en PROD.
