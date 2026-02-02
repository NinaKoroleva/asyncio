import asyncio
import datetime

import aiohttp
from more_itertools import chunked

from models import DbSession, SwapiPeople, init_orm

MAX_REQUESTS = 5
API_URL = "https://www.swapi.tech/api/people"


async def get_person(person_id: int, http_session: aiohttp.ClientSession):
    async with http_session.get(f"{API_URL}/{person_id}") as response:
        if response.status != 200:
            return None
        data = await response.json()
        return data


def transform_person(data: dict) -> SwapiPeople:
    props = data["result"]["properties"]
    return SwapiPeople(
        id=int(data["result"]["uid"]),
        name=props["name"],
        birth_year=props["birth_year"],
        eye_color=props["eye_color"],
        gender=props["gender"],
        hair_color=props["hair_color"],
        homeworld=props["homeworld"],
        mass=props["mass"],
        skin_color=props["skin_color"],
    )


async def insert_people(people: list[dict]):
    orm_objects = [
        transform_person(person)
        for person in people
        if person is not None
    ]

    async with DbSession() as session:
        session.add_all(orm_objects)
        await session.commit()


async def main():
    await init_orm()

    async with aiohttp.ClientSession() as http_session:
        people_ids = range(1, 101)

        for ids_chunk in chunked(people_ids, MAX_REQUESTS):
            coros = [get_person(i, http_session) for i in ids_chunk]
            results = await asyncio.gather(*coros)

            task = asyncio.create_task(insert_people(results))

    tasks = asyncio.all_tasks()
    tasks.remove(asyncio.current_task())
    await asyncio.gather(*tasks)


start = datetime.datetime.now()
asyncio.run(main())
print(datetime.datetime.now() - start)
