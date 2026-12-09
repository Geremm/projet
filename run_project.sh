#!/bin/bash

# Naviguer vers le répertoire du projet
cd "$(dirname "$0")"

# Vérifier les dépendances Python (si applicable)
if [ -f "requirements.txt" ]; then
    echo "Installation des dépendances Python..."
    pip install -r requirements.txt
fi

# Vérifier les dépendances Node.js (si applicable)
if [ -f "package.json" ]; then
    echo "Installation des dépendances Node.js..."
    npm install
fi

# Exécuter le projet (remplacez par la commande appropriée)
echo "Exécution du projet..."
# Exemple pour un script Python
python3 main.py

# Exemple pour un projet Node.js
# node app.js

# Fin du script
echo "Exécution terminée."
