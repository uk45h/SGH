-- Unikalne kombinacje miasta z bazy klientow i nazwy ze slownika miast,
-- laczone po matchcode (inner join)
SELECT DISTINCT
    k.miasto_zameldowania,
    k.ulica_zamieszkania,
    m.nazwa
FROM sgh.public.baza_klientow_mc AS k
INNER JOIN sgh.public.miasto_mc AS m
    ON k.miasto_zameldowania_matchcode = m.nazwa_matchcode
ORDER BY k.miasto_zameldowania, m.nazwa;
