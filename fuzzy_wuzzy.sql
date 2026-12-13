use sgh.public;

create or replace function fuzzy_ratio(text1 string, test2 string)
returns int
language python
runtime_version = '3.10'
packages = ('fuzzywuzzy','python-levenshtein')
handler = 'fuzzywuzzy'
as
$$
from fuzzywuzzy import fuzz
from fuzzywuzzy import process
def fuzzywuzzy(text1,text2):
    ratio = fuzz.ratio(text1,text2)
    return ratio
$$;

create or replace function fuzzy_partial_ratio(text1 string, test2 string)
returns int
language python
runtime_version = '3.10'
packages = ('fuzzywuzzy','python-levenshtein')
handler = 'fuzzywuzzy'
as
$$
from fuzzywuzzy import fuzz
from fuzzywuzzy import process
def fuzzywuzzy(text1,text2):
    ratio = fuzz.partial_ratio(text1,text2)
    return ratio
$$;

create or replace function fuzzy_token_sort_ratio(text1 string, test2 string)
returns int
language python
runtime_version = '3.10'
packages = ('fuzzywuzzy','python-levenshtein')
handler = 'fuzzywuzzy'
as
$$
from fuzzywuzzy import fuzz
from fuzzywuzzy import process
def fuzzywuzzy(text1,text2):
    ratio = fuzz.token_sort_ratio(text1,text2)
    return ratio
$$;

-- FUZZY_RATIO: zwykłe podobieństwo dwóch całych napisów (0-100),
-- liczone na podstawie odległości Levenshteina:
-- 2 * liczba_zgodnych_znaków / (dł1 + dł2) * 100.
-- Kolejność znaków i słów ma znaczenie, dodatkowe znaki obniżają wynik.
-- Tu: dopisek " S." obniża wynik (~91).
select fuzzy_ratio('Łukasz Leszewski S.','Łukasz Leszewski');

-- FUZZY_PARTIAL_RATIO: szuka najlepszego dopasowania krótszego napisu
-- do fragmentu dłuższego. Jeśli krótszy napis w całości mieści się
-- w dłuższym, wynik = 100. Ignoruje "nadmiarowe" znaki dłuższego napisu.
select fuzzy_partial_ratio('Łukasz Leszewski S.','Łukasz Leszewski');
-- Kolejność argumentów nie ma znaczenia - wynik też 100.
select fuzzy_partial_ratio('Łukasz Leszewski','Łukasz Leszewski S.');

-- Zamieniona kolejność imienia i nazwiska:
-- RATIO i PARTIAL_RATIO porównują znak po znaku, więc wynik mocno spada.

select fuzzy_ratio('Łukasz Leszewski S.','Leszewski Łukasz');
select fuzzy_partial_ratio('Łukasz Leszewski S.','Leszewski Łukasz');

-- FUZZY_TOKEN_SORT_RATIO: dzieli napisy na słowa (tokeny), usuwa znaki
-- interpunkcyjne, zmienia na małe litery, sortuje słowa alfabetycznie
-- i dopiero wtedy liczy RATIO. Kolejność słów przestaje mieć znaczenie.
-- Tu: wysoki wynik, obniża go tylko dodatkowy token "S".
select fuzzy_token_sort_ratio('Łukasz Leszewski S.','Leszewski Łukasz');
-- Te same słowa w innej kolejności -> 100.
select fuzzy_token_sort_ratio('Łukasz Leszewski S.','Leszewski S. Łukasz');

