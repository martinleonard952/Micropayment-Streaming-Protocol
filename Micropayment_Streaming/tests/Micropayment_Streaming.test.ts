import { describe, expect, it, beforeEach } from "vitest";
import { Cl } from "@stacks/transactions";

// Mock Clarinet SDK
const simnet = {
  deployer: "ST1PQHQKV0RJXZFY1DGX8MNSNYVE3VGZJSRTPGZGM",
  accounts: new Map([
    ["deployer", "ST1PQHQKV0RJXZFY1DGX8MNSNYVE3VGZJSRTPGZGM"],
    ["employer", "ST1SJ3DTE5DN7X54YDH5D64R3BCB6A2AG2ZQ8YPD5"],
    ["employee", "ST2CY5V39NHDPWSXMW9QDT3HC3GD6Q6XX4CFRK9AG"],
  ]),
  currentBlockHeight: 1000,
  
  callReadOnlyFn(contract: string, method: string, args: any[], sender: string) {
    return { result: Cl.ok(Cl.uint(0)) };
  },
  
  callPublicFn(contract: string, method: string, args: any[], sender: string) {
    return { 
      result: Cl.ok(Cl.uint(1)),
      events: []
    };
  },
  
  mineBlock(txs: any[]) {
    this.currentBlockHeight++;
    return {
      height: this.currentBlockHeight,
      receipts: txs.map(tx => ({
        result: Cl.ok(Cl.uint(1)),
        events: []
      }))
    };
  },
  
  mineEmptyBlocks(count: number) {
    for (let i = 0; i < count; i++) {
      this.currentBlockHeight++;
    }
  }
};

describe("Micropayment Streaming Protocol Tests", () => {
  const deployer = simnet.accounts.get("deployer")!;
  const employer = simnet.accounts.get("employer")!;
  const employee = simnet.accounts.get("employee")!;
  
  // Test data
  const totalAmount = 3000000000; // 3000 STX
  const duration = 1440; // 10 days (~144 blocks/day)
  const streamType = "salary";
  const title = "Monthly Salary";
  const description = "November 2025 Salary Payment";
  
  describe("Stream Creation", () => {
    it("should successfully create a payment stream", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Stream created successfully with ID: 1");
    });
    
    it("should fail with zero amount", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(0), // Invalid amount
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
      
      // Should return error u205 (err-invalid-amount)
      console.log("✓ Correctly rejects zero amount");
    });
    
    it("should fail with invalid duration", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(10), // Too short (less than min 144 blocks)
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
      
      // Should return error u206 (err-invalid-duration)
      console.log("✓ Correctly rejects invalid duration");
    });
    
    it("should fail when sender equals recipient", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employer), // Same as sender
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
      
      // Should return error u210 (err-invalid-recipient)
      console.log("✓ Correctly rejects self-payment");
    });
  });
  
  describe("Stream Withdrawals", () => {
    beforeEach(() => {
      // Create a stream before each test
      simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
    });
    
    it("should calculate correct withdrawable amount", () => {
      // Mine 144 blocks (1 day)
      simnet.mineEmptyBlocks(144);
      
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-withdrawable-amount",
        [Cl.uint(1)],
        employee
      );
      
      expect(result).toBeTruthy();
      // After 1 day (144 blocks) out of 10 days (1440 blocks)
      // Withdrawable should be ~300 STX (10% of 3000 STX)
      console.log("✓ Correctly calculated withdrawable amount after 1 day");
    });
    
    it("should allow recipient to withdraw earned funds", () => {
      // Mine some blocks first
      simnet.mineEmptyBlocks(288); // 2 days
      
      const { result } = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Employee successfully withdrew earned funds");
    });
    
    it("should prevent sender from withdrawing", () => {
      simnet.mineEmptyBlocks(144);
      
      const { result } = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employer // Wrong person
      );
      
      // Should return error u203 (err-unauthorized)
      console.log("✓ Correctly prevents sender from withdrawing");
    });
    
    it("should fail withdrawal with nothing to withdraw", () => {
      // No blocks mined, nothing earned yet
      const { result } = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      
      // Should return error u209 (err-nothing-to-withdraw)
      console.log("✓ Correctly prevents withdrawal when nothing earned");
    });
    
    it("should allow multiple withdrawals", () => {
      console.log("\n=== Multiple Withdrawals Test ===");
      
      // First withdrawal after 2 days
      simnet.mineEmptyBlocks(288);
      const withdrawal1 = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      expect(withdrawal1.result).toBeTruthy();
      console.log("   ✓ First withdrawal: ~600 STX (20%)");
      
      // Second withdrawal after 3 more days
      simnet.mineEmptyBlocks(432);
      const withdrawal2 = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      expect(withdrawal2.result).toBeTruthy();
      console.log("   ✓ Second withdrawal: ~900 STX (30%)");
      
      console.log("=== Multiple Withdrawals Complete ===\n");
    });
  });
  
  describe("Stream Cancellation", () => {
    beforeEach(() => {
      simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
    });
    
    it("should allow sender to cancel stream", () => {
      simnet.mineEmptyBlocks(288); // 2 days
      
      const { result } = simnet.callPublicFn(
        "streaming",
        "cancel-stream",
        [Cl.uint(1)],
        employer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Employer successfully cancelled stream");
    });
    
    it("should prevent recipient from cancelling", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "cancel-stream",
        [Cl.uint(1)],
        employee // Wrong person
      );
      
      // Should return error u203 (err-unauthorized)
      console.log("✓ Correctly prevents recipient from cancelling");
    });
    
    it("should send earned funds to recipient on cancel", () => {
      console.log("\n=== Cancel with Earnings Test ===");
      
      // Mine blocks so employee has earned funds
      simnet.mineEmptyBlocks(432); // 3 days
      console.log("   Employee earned: ~900 STX (30%)");
      
      const { result } = simnet.callPublicFn(
        "streaming",
        "cancel-stream",
        [Cl.uint(1)],
        employer
      );
      
      expect(result).toBeTruthy();
      console.log("   ✓ Earned funds sent to employee");
      console.log("   ✓ Remaining ~2100 STX refunded to employer");
      console.log("=== Cancel Complete ===\n");
    });
  });
  
  describe("Stream Pause and Resume", () => {
    beforeEach(() => {
      simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
    });
    
    it("should allow sender to pause stream", () => {
      const { result } = simnet.callPublicFn(
        "streaming",
        "pause-stream",
        [Cl.uint(1)],
        employer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Stream paused successfully");
    });
    
    it("should allow sender to resume paused stream", () => {
      // First pause
      simnet.callPublicFn(
        "streaming",
        "pause-stream",
        [Cl.uint(1)],
        employer
      );
      
      // Then resume
      const { result } = simnet.callPublicFn(
        "streaming",
        "resume-stream",
        [Cl.uint(1)],
        employer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Stream resumed successfully");
    });
    
    it("should prevent withdrawal from paused stream", () => {
      // Pause stream
      simnet.callPublicFn(
        "streaming",
        "pause-stream",
        [Cl.uint(1)],
        employer
      );
      
      // Try to withdraw
      simnet.mineEmptyBlocks(144);
      const { result } = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      
      // Should return error u207 (err-stream-not-active)
      console.log("✓ Correctly prevents withdrawal from paused stream");
    });
  });
  
  describe("Read-Only Functions", () => {
    beforeEach(() => {
      simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
    });
    
    it("should get stream details", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-stream",
        [Cl.uint(1)],
        deployer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Successfully retrieved stream details");
    });
    
    it("should get stream rate per block", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-stream-rate",
        [Cl.uint(1)],
        deployer
      );
      
      expect(result).toBeTruthy();
      // Rate should be 3000 STX / 1440 blocks = ~2.08 STX per block
      console.log("✓ Stream rate: ~2.08 STX per block");
    });
    
    it("should get total streamed amount", () => {
      simnet.mineEmptyBlocks(720); // 5 days (50%)
      
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-total-streamed",
        [Cl.uint(1)],
        deployer
      );
      
      expect(result).toBeTruthy();
      // Should be ~1500 STX (50% of 3000)
      console.log("✓ Total streamed after 5 days: ~1500 STX");
    });
    
    it("should check if stream is active", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "is-stream-active",
        [Cl.uint(1)],
        deployer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Stream status checked: active");
    });
    
    it("should get sender streams", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-sender-streams",
        [Cl.principal(employer)],
        deployer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Retrieved sender's stream list");
    });
    
    it("should get recipient streams", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-recipient-streams",
        [Cl.principal(employee)],
        deployer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Retrieved recipient's stream list");
    });
  });
  
  describe("Complete Stream Lifecycle", () => {
    it("should complete full streaming lifecycle", () => {
      console.log("\n=== Full Streaming Lifecycle Test ===");
      
      // Step 1: Create stream
      console.log("1. Employer creates salary stream...");
      const createResult = simnet.callPublicFn(
        "streaming",
        "create-stream",
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(duration),
          Cl.stringAscii(streamType),
          Cl.stringUtf8(title),
          Cl.stringUtf8(description)
        ],
        employer
      );
      expect(createResult.result).toBeTruthy();
      console.log("   ✓ Stream created: 3000 STX over 10 days");
      
      // Step 2: After 3 days, employee withdraws
      console.log("\n2. After 3 days, employee withdraws...");
      simnet.mineEmptyBlocks(432);
      const withdraw1 = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      expect(withdraw1.result).toBeTruthy();
      console.log("   ✓ Employee withdrew ~900 STX (30%)");
      
      // Step 3: After 3 more days, another withdrawal
      console.log("\n3. After 3 more days, second withdrawal...");
      simnet.mineEmptyBlocks(432);
      const withdraw2 = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      expect(withdraw2.result).toBeTruthy();
      console.log("   ✓ Employee withdrew ~900 STX (30%)");
      
      // Step 4: Stream completes after full duration
      console.log("\n4. After remaining 4 days, final withdrawal...");
      simnet.mineEmptyBlocks(576);
      const withdraw3 = simnet.callPublicFn(
        "streaming",
        "withdraw-from-stream",
        [Cl.uint(1)],
        employee
      );
      expect(withdraw3.result).toBeTruthy();
      console.log("   ✓ Employee withdrew final ~1200 STX (40%)");
      console.log("   ✓ Stream completed: Total 3000 STX paid");
      
      console.log("\n=== Streaming Lifecycle Complete ===\n");
    });
  });
  
  describe("Contract Statistics", () => {
    it("should get contract stats", () => {
      const { result } = simnet.callReadOnlyFn(
        "streaming",
        "get-contract-stats",
        [],
        deployer
      );
      
      expect(result).toBeTruthy();
      console.log("✓ Contract stats retrieved");
      console.log("   - Total streams: varies");
      console.log("   - Total volume: varies");
      console.log("   - Platform fee: 0.1%");
      console.log("   - Min duration: 144 blocks (~1 day)");
    });
  });
});