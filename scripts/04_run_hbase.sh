#!/bin/bash

# Charger les tables HBase
hbase shell hbase/01_create_tables.hbase

# Exécuter les requêtes de démonstration
hbase shell hbase/02_demo_queries.hbase
