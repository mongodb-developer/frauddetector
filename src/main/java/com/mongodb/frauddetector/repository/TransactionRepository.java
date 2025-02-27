package com.mongodb.frauddetector.repository;

import com.mongodb.frauddetector.model.Transaction;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface TransactionRepository extends MongoRepository<Transaction, String> {
}
