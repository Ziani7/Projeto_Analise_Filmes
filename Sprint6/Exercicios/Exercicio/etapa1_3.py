<<<<<<< HEAD
import random
import names
import os
import time

print("Etapa 1 - Lista com 250 números aleatórios invertidos")
numeros = [random.randint(1, 1000) for _ in range(250)]
numeros.reverse()
print(numeros)

print("\nEtapa 2 - Lista de animais ordenada")
animais = ['cachorro', 'gato', 'papagaio', 'tigre', 'urso', 'leão', 'cavalo', 'elefante', 'zebra', 'camelo',
           'cobra', 'jacaré', 'macaco', 'pato', 'galinha', 'rato', 'porco', 'ovelha', 'girafa', 'coelho']

animais.sort()
[print(animal) for animal in animais]

with open("animais.txt", "w", encoding="utf-8") as f:
    for animal in animais:
        f.write(animal + '\n')

print("\nEtapa 3 - Geração de nomes aleatórios")

random.seed(48)
qtd_nomes_unicos = 39080
qtd_nomes_aleatorios = 10000000

aux = [names.get_full_name() for _ in range(qtd_nomes_unicos)]

print(f'Gerando {qtd_nomes_aleatorios} nomes aleatórios...')
dados = [random.choice(aux) for _ in range(qtd_nomes_aleatorios)]

with open("nomes_aleatorios.txt", "w", encoding="utf-8") as f:
    for nome in dados:
        f.write(nome + '\n')

print("Arquivo nomes_aleatorios.txt gerado com sucesso!")
=======
import random
import names
import os
import time

print("Etapa 1 - Lista com 250 números aleatórios invertidos")
numeros = [random.randint(1, 1000) for _ in range(250)]
numeros.reverse()
print(numeros)

print("\nEtapa 2 - Lista de animais ordenada")
animais = ['cachorro', 'gato', 'papagaio', 'tigre', 'urso', 'leão', 'cavalo', 'elefante', 'zebra', 'camelo',
           'cobra', 'jacaré', 'macaco', 'pato', 'galinha', 'rato', 'porco', 'ovelha', 'girafa', 'coelho']

animais.sort()
[print(animal) for animal in animais]

with open("animais.txt", "w", encoding="utf-8") as f:
    for animal in animais:
        f.write(animal + '\n')

print("\nEtapa 3 - Geração de nomes aleatórios")

random.seed(48)
qtd_nomes_unicos = 39080
qtd_nomes_aleatorios = 10000000

aux = [names.get_full_name() for _ in range(qtd_nomes_unicos)]

print(f'Gerando {qtd_nomes_aleatorios} nomes aleatórios...')
dados = [random.choice(aux) for _ in range(qtd_nomes_aleatorios)]

with open("nomes_aleatorios.txt", "w", encoding="utf-8") as f:
    for nome in dados:
        f.write(nome + '\n')

print("Arquivo nomes_aleatorios.txt gerado com sucesso!")
>>>>>>> 26833316cd0ade28f96d686af709df1c3fa6d920
