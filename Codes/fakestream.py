import time
from faker import Faker
from faker.providers.company.en_PH import Provider



fake=Faker()
fake.add_provider(Provider)
while True:
    product = fake.random_company_product()
    quantity = fake.random_int(min=0, max=15)
    price = fake.random_int(min=10, max=500)

    print(product, quantity, price)

    time.sleep(1)