from abc import ABC, abstractmethod
from typing import Dict, Optional, Iterable, List
import redis
from pymongo import MongoClient
from neo4j import GraphDatabase

# There are frequent issues with the cassandra library, so have a check whether it can be used
cassie_works = True
try:
    from cassandra.cluster import Cluster
except Exception:
    cassie_works = False

#--------------------------------- Data Manager ----------------------------------

# The abstract class
class Subject(ABC):
    @abstractmethod
    def add_api(self, api):
        raise NotImplementedError
    
    @abstractmethod
    def remove_api(self, api):
        raise NotImplementedError
    
    @abstractmethod
    def insert_data(self, data: Dict):
        raise NotImplementedError
    
    @abstractmethod
    def read_data(self, data: Dict):
        raise NotImplementedError
    
    @abstractmethod
    def update_data(self, data: Dict):
        raise NotImplementedError
    
    @abstractmethod
    def delete_data(self, data: Dict):
        raise NotImplementedError

# The concrete class
class Data_manager(Subject):

    def __init__(self):
        self._apiSet = set()

    def add_api(self, api):
        self._apiSet.add(api)
    
    def remove_api(self, api):
        self._apiSet.discard(api)
    
    def insert_data(self, data: Dict):
        for api in self._apiSet:
            api.insert_into_db(data)
    
    def read_data(self, data: Dict):
        for api in self._apiSet:
            api.read_from_db(data)
    
    def update_data(self, data: Dict, update: Dict):
        for api in self._apiSet:
            api.update_db(data, update)
    
    def delete_data(self, data: Dict):
        for api in self._apiSet:
            api.delete_from_db(data)

#----------------------------------- API -------------------------------------

# The abstract class
class API(ABC):

    # Default values are provided for the database and the table, but custom names are allowed as well
    def __init__(self, db="TestDB", table="TestTable"):
        self._db = db
        self._table = table

    @abstractmethod
    def insert_into_db(self, item: Dict):
        raise NotImplementedError

    @abstractmethod
    def read_from_db(self, item: Dict):
        raise NotImplementedError

    @abstractmethod
    def update_db(self, item: Dict, update: Dict):
        raise NotImplementedError

    @abstractmethod
    def delete_from_db(self, item: Dict):
        raise NotImplementedError
    
    @abstractmethod
    def connect_to_db(self, db, table):
        raise NotImplementedError
    
    # @abstractmethod
    # def close_connection(self, db, table):
    #     raise NotImplementedError

# Concrete classes    
class Redis_API(API):
    def insert_into_db(self, item: Dict):
        redis_client = self.connect_to_db(self._db, self._table)
        redis_id = redis_client.lindex('id_list', -1)
        if redis_id == None:
            redis_id = 1
        else:
            redis_id = int(redis_id) + 1 # The id is returned as a string and must be cast to integer
        redis_client.rpush('id_list', f'{redis_id}')
        
        for key, value in item.items():
            redis_client.hset(f'{redis_id}', f'{key}', f'{value}')

    def read_from_db(self, item: Dict):
        redis_client = self.connect_to_db(self._db, self._table)
        id = self.find_id(item)
        if id != None:
            result = redis_client.hgetall(id)
            print(result)

    def update_db(self, item: Dict, update: Dict):
        redis_client = self.connect_to_db(self._db, self._table)
        id = self.find_id(item)
        if id != None:
            if redis_client.exists(id):
                redis_client.hset(id, mapping=update)

    def delete_from_db(self, item: Dict):
        redis_client = self.connect_to_db(self._db, self._table)
        id = self.find_id(item)
        if id != None:
            redis_client.lrem('id_list', 0, id) # Remove the id from the id list. They should be unique, so removing all should be one
            redis_client.delete(id) # Remove all hashed data

    # redis does not actually use the db or table, but require them as parameters to stay consistent with the other classes
    def connect_to_db(self, db, table):
        # r = redis.Redis(host='127.0.0.1', port= 6379, db=0, password='', decode_responses=True)
        # Connect to a local redis server
        redis_client = redis.StrictRedis(host='localhost', port=6379, decode_responses=True, protocol=2) # protocol 2 is only needed for older versions of redis

        return redis_client
    
    # def close_connection(self, db, table):
    #     redis_client.close()

    # Helper function to get the id used by redis from the provided dictionary, assuming it exists in the database
    def find_id(self, item: Dict):
        redis_client = self.connect_to_db(self._db, self._table)
        key, value = next(iter(item.items()))
        for id in redis_client.lrange('id_list', 0, -1):
            if redis_client.hget(id, key) == value:
                return id
        return None

# Only instantiate the Cassandra API if the library was successfully imported
if cassie_works:
    class Cassandra_API(API):
        def insert_into_db(self, item: Dict):
            session = self.connect_to_db(self._db, self._table)
            session.execute(f"INSERT INTO {self._table} (id) VALUES (uuid())")
            for key, value in item.items():
                session.execute(f"INSERT INTO {self._table} ({key}) VALUES ({value});") # I think this will work, but it's probably not the best solution

        def read_from_db(self, item: Dict):
            session = self.connect_to_db(self._db, self._table)
            session.execute(f"SELECT * FROM {self._table} WHERE {item.key} = {item.value};")

        def update_db(self, item: Dict, update: Dict):
            session = self.connect_to_db(self._db, self._table)
            session.execute(f"UPDATE {self._table} SET {update.key} = {update.value} WHERE {item.key} = {item.value};")

        def delete_from_db(self, item: Dict):
            session = self.connect_to_db(self._db, self._table)
            session.execute(f"DELETE FROM {self._table} WHERE {item.key} = {item.value} IF EXISTS;")
        
        def connect_to_db(self, db, table):
            #Create clstr instance
            clstr = Cluster()

            #Connect your session
            session = clstr.connect()

            #Create a keyspace if it doesn't exist
            session.execute(f"CREATE KEYSPACE IF NOT EXIST {db} WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 3}");

            session.execute(f"USE {table}")

            return session

        # def close_connection(self, db, table):
        #     session = self.connect_to_db(self._db, self._table)
        #     session.execute(f"DROP {table}")
        #     session.execute(f"DROP {db}")
        #     session.shutdown()
        #     clstr.shutdown()

# By default mongodb will modify the inserted data by adding an _id field, which messes up the other APIs
# Use .copy() for all inserted values to prevent this    
class MongoDB_API(API):
    def insert_into_db(self, item: Dict):
        collection = self.connect_to_db(self._db, self._table)
        #Insert a single document
        insert_result = collection.insert_one(item.copy())

    def read_from_db(self, item: Dict):
        collection = self.connect_to_db(self._db, self._table)
        #Find all documents matching
        find_result = collection.find(item.copy())
        for document in find_result:
            print(document)

    def update_db(self, item: Dict, update: Dict):
        collection = self.connect_to_db(self._db, self._table)
        #Update all matching documents
        update_result = collection.update_many(item.copy(), {"$set": update.copy()})

    def delete_from_db(self, item: Dict):
        collection = self.connect_to_db(self._db, self._table)
        #Delete all matching documents
        delete_result = collection.delete_many(item.copy())
    
    def connect_to_db(self, db, table):
        #Creating instance of MongoClient
        client = MongoClient("mongodb://localhost:27017/") #This is the default. Can be left empty with the same result

        #Access your database
        db = client[f"{db}"]

        #Access your existing collection
        collection = db[f"{table}"]

        return collection
    
    # def close_connection(self, db, table):
    #     collection.drop()
    #     client.close()


# A Neo4j server must be running for this API to successfully connect
class Neo4j_API(API):

    def insert_into_db(self, item: Dict):
        session = self.connect_to_db(self._db, self._table)
        create_data = f"""
CREATE (n:label $properties)
"""
        create_result = session.run(create_data, properties = item).data()

    def read_from_db(self, item: Dict):
        session = self.connect_to_db(self._db, self._table)
        query = f"""
    MATCH (n:label)
    WHERE all(k IN keys($properties) WHERE n[k] = $properties[k])
    RETURN n
"""
        find_result = session.run(query, properties = item).data()
        for document in find_result:
            print(document)

    def update_db(self, item: Dict, update: Dict):
        session = self.connect_to_db(self._db, self._table)
        update_data = f"""
    MATCH (n:label)
    WHERE all(k IN keys($properties) WHERE n[k] = $properties[k])
    SET n += $newproperties
"""
        update_result = session.run(update_data, properties = item, newproperties = update).data()

    def delete_from_db(self, item: Dict):
        session = self.connect_to_db(self._db, self._table)
        delete_data = f"""
    MATCH (n:label)
    WHERE all(k IN keys($properties) WHERE n[k] = $properties[k])
    DETACH DELETE n
"""
        delete_result = session.run(delete_data, properties = item).data()

    def connect_to_db(self, db, table):
        AURA_CONNECTION_URI = "bolt://localhost:7687/"
        AURA_USERNAME = "neo4j"
        AURA_PASSWORD = input("Input the Neo4j password:") # It is possible to provide the password directly, if security is not a concern

        # Instantiate the driver
        driver = GraphDatabase.driver(
            AURA_CONNECTION_URI,
            auth = (AURA_USERNAME, AURA_PASSWORD)
        )

        session = driver.session()

        return session
    
    # def close_connection(self, db, table):
    #     driver.close()
    
# Demonstration of use
if __name__ == "__main__":
    testManager = Data_manager()
    Red = Redis_API()
    testManager.add_api(Red)
    Mongo = MongoDB_API()
    testManager.add_api(Mongo)
    Neo = Neo4j_API()
    testManager.add_api(Neo)
    if cassie_works:
        Cassie = Cassandra_API()
        testManager.add_api(Cassie)

    print("Inserting data")
    testManager.insert_data({"Name": "Bill", "Age": 67})
    testManager.read_data({"Name": "Bill"})
    testManager.update_data({"Name": "Bill"}, {"Age": 89})
    print("Updated")
    testManager.read_data({"Name": "Bill"})
    testManager.delete_data({"Name": "Bill"})
    print("Deleted")
    testManager.read_data({"Name": "Bill"})