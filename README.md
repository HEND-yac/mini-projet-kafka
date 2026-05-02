# TP Kafka Pipeline de logs en temps réel

##Description
Ce projet implémente un pipeline de traitement de logs en temps réel avec Apache Kafka.  
Il simule plusieurs caisses (POS) envoyant des événements (VENTE, RETOUR, OUVERTURE) vers un topic Kafka.

Deux consommateurs traitent ces événements :
- Calcul du chiffre d’affaires par ville
- Détection des retours anormaux (> 200 DT)

*Fonctionnalités
Génération d’événements en continu
Partitionnement par ville (ordre garanti)
Calcul du chiffre d’affaires en temps réel
Détection des retours supérieurs à 200 DT
Envoi des alertes dans un topic dédié
Gestion du LAG
Rebalance automatique des consommateurs

*Tests réalisés
Lancement avec 1 simulateur et 2 consommateurs
Lancement avec plusieurs simulateurs
Rebalance avec plusieurs consommateurs
Simulation de panne (arrêt d’un consumer)
Observation du LAG avec kafka-consumer-groups


##Prérequis

- Java 17+
- Maven
- Apache Kafka installé et lancé

## Lancement

### 1. Démarrer Kafka

```bash
kafka-server-start

### 2 Pour créer les topics : 
kafka-topics --create --bootstrap-server localhost:9092 --topic pos-events --partitions 4 --replication-factor 1

kafka-topics --create --bootstrap-server localhost:9092 --topic alertes-retours --partitions 1 --replication-factor 1

### 3 Pour compiler le projet : 
mvn clean compile

### 4 Pour lancer les composants
-Simulateur (Producer)
mvn exec:java -Dexec.mainClass=tn.utm.kafka.SimulateurCaisse
-Chiffre d’affaires (Consumer)
mvn exec:java -Dexec.mainClass=tn.utm.kafka.ChiffreAffairesParVille
-Détecteur d’anomalies (Consumer)
mvn exec:java -Dexec.mainClass=tn.utm.kafka.DetecteurAnomalies



### 5 Observer le LAG
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group ca-1

# CE QUE TU FAIS MAINTENANT

```powershell
notepad README.md