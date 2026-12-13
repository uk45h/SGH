use role sysadmin;
use warehouse transforming;
use my_test_db.public;

select jarowinkler_similarity('Warszawa','WarsYawa') as similarity;
select jarowinkler_similarity('Warszawa','Karszawa') as similarity;

select editdistance('Warszawa','WarsYawa') as distance;
select editdistance('Warszawa','Karszawa') as distance;

