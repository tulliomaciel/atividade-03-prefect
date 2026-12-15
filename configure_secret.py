"""Cria/atualiza o Secret Block sem imprimir a chave."""
import getpass

from prefect.blocks.system import Secret


if __name__ == "__main__":
    chave = getpass.getpass("Cole a API key do OpenWeatherMap (não será exibida): ").strip()
    if not chave:
        raise SystemExit("Chave vazia; nenhuma alteração realizada.")
    Secret(value=chave).save("openweathermap-api-key", overwrite=True)
    print("Secret Block 'openweathermap-api-key' salvo; valor não exibido.")

