from prefect import flow
#Тест для  prefect
@flow
def test_flow():
    print("Prefect OK")

if __name__ == "__main__":
    test_flow()
