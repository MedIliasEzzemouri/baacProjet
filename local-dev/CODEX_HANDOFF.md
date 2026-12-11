# Reprise dans une session Codex locale

Dossier Mac autorise par l'utilisateur :
`/Users/iliasezzemouri/Documents/projetbigdata`

Objectif : poursuivre le NOUVEAU projet Framework Big Data en local pendant que
l'acces Onyxia refuse les identifiants. Les anciens labs 1 a 10 sont un travail
distinct : leurs rapports ne constituent pas des preuves du nouveau projet.

1. Lire les AGENTS.md applicables, puis `local-dev/Framework_Big_Data_project.md`.
2. Inspecter le projet existant et `git status` avant toute modification. Identifier
   le sujet, le dataset, les auteurs et le pipeline deja present. Ne pas remplacer
   ces choix sans motif ni supprimer les fichiers du projet.
3. Verifier Docker Desktop et `docker compose version` sur CE Mac. Ne pas confondre
   la disponibilite d'outils sur un serveur distant avec celle de l'ordinateur.
4. Lire `local-dev/README.md`. Construire les images et executer le diagnostic reel.
   Si Docker ou Python manque, expliquer le prerequis et utiliser les sources officielles.
5. Adapter la configuration du vrai pipeline au S3 local. Choisir les connecteurs
   necessaires d'apres le code, puis executer et verifier le pipeline et ses resultats.
6. Documenter les tailles reelles des donnees brutes, les lignes de mauvaise qualite,
   les transformations et une verification independante. Pas de faux tests ni de
   captures generees avec des resultats qui n'ont pas ete observes.
7. Respecter les dossiers README.md, evidence/, src/ et k8s/ si utilise. Le README de
   rendu doit tenir sur une page, selon l'ordre demande dans l'enonce. Les fichiers
   local-dev sont un support de developpement, pas le rapport final.
8. Conserver de vrais commits et les vraies dates/contributions. Ne pas publier sur
   GitHub sans examiner les fichiers et les secrets avant publication.
9. Le rapport final doit tenir sur quatre pages, annexes incluses. Identifier les
   preuves locales comme locales. La substitution des preuves Onyxia demande l'accord
   de l'enseignante ; la creation de ce kit ne prouve pas cette autorisation.

Stack des anciens labs connue : Python/uv, Spark, DuckDB, S3 SeaweedFS, dbt,
Iceberg, Polaris et Trino 480. Le nouveau projet laisse le choix des outils : ne pas
installer toute la stack des dix labs sans besoin du pipeline.

Limite de la preparation dans ChatGPT : ce kit a ete prepare sur Linux distant.
Docker n'y etait pas disponible. Ni la construction Docker ni le diagnostic S3/Spark
n'ont donc ete verifies sur le Mac. Les executer avant de declarer l'environnement pret.
