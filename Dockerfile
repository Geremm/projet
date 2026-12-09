FROM bde2020/spark-python-template:3.1.2-hadoop3.2

# Copier le projet dans le conteneur
COPY . /app

# Définir le répertoire de travail
WORKDIR /app

# Installer les outils de compilation et les dépendances Python
RUN apt-get update && apt-get install -y \
    build-essential \
    gcc \
    gfortran \
    libblas-dev \
    liblapack-dev \
    python3-dev \
    && pip install --upgrade pip \
    && pip install -r requirements.txt \
    && apt-get clean

# Commande par défaut
CMD ["bash"]