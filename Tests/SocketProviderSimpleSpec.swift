//
//  SocketProviderSimpleTests.swift
//  FeathersSwiftSocketIOTests
//
//  Created by Tests on 2025.
//  Copyright © 2025 FeathersJS. All rights reserved.
//

import Foundation
import XCTest
import ReactiveSwift
import SocketIO
import Feathers
@testable import FeathersSwiftSocketIO

class SocketProviderSimpleTests: XCTestCase {
    
    func testInitializeWithCorrectProperties() {
        let url = URL(string: "http://localhost:3030")!
        let manager = SocketManager(socketURL: url, config: [.log(false), .compress])
        let provider = SocketProvider(manager: manager, timeout: 5.0)
        
        XCTAssertEqual(provider.baseURL.absoluteString, "http://localhost:3030")
        XCTAssertTrue(provider.supportsRealtimeEvents)
    }
    
    func testHandleDifferentTimeoutValues() {
        let url = URL(string: "http://localhost:3030")!
        let manager = SocketManager(socketURL: url, config: [.log(false)])
        
        let provider1 = SocketProvider(manager: manager, timeout: 1.0)
        let provider2 = SocketProvider(manager: manager, timeout: 10.0)
        
        XCTAssertEqual(provider1.baseURL, provider2.baseURL)
        XCTAssertEqual(provider1.supportsRealtimeEvents, provider2.supportsRealtimeEvents)
    }
    
    func testHandleSocketManagerConfiguration() {
        let url = URL(string: "ws://example.com:8080")!
        let config: SocketIOClientConfiguration = [
            .log(false),
            .compress,
            .connectParams(["token": "test-token"])
        ]
        let manager = SocketManager(socketURL: url, config: config)
        let provider = SocketProvider(manager: manager)
        
        XCTAssertEqual(provider.baseURL.absoluteString, "ws://example.com:8080")
        XCTAssertTrue(provider.supportsRealtimeEvents)
    }
    
    func testCreateProviderWithDefaultTimeout() {
        let url = URL(string: "http://localhost:3030")!
        let manager = SocketManager(socketURL: url, config: [.log(false)])
        let provider = SocketProvider(manager: manager) // Using default timeout
        
        XCTAssertNotNil(provider.baseURL)
        XCTAssertTrue(provider.supportsRealtimeEvents)
    }

    func testPaginatedResponseAcceptsNSNumberAndDouble() {
        let url = URL(string: "http://localhost:3030")!
        let manager = SocketManager(socketURL: url, config: [.log(false)])
        let provider = SocketProvider(manager: manager)
        let payload: [String: Any] = [
            "total": NSNumber(value: 42),
            "limit": Double(10),
            "skip": NSNumber(value: 0),
            "data": [
                ["id": "1"]
            ]
        ]

        let result = provider.handleResponseData(data: [payload])

        switch result {
        case .success(let response):
            XCTAssertEqual(response.pagination?.total, 42)
            XCTAssertEqual(response.pagination?.limit, 10)
            XCTAssertEqual(response.pagination?.skip, 0)
            if case .list(let data) = response.data {
                XCTAssertEqual(data.count, 1)
            } else {
                XCTFail("Expected list response data")
            }
        case .failure:
            XCTFail("Expected success")
        }
    }
}
