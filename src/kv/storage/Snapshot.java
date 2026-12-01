package kv.storage;

import java.util.Map;

public class Snapshot {
	private Map<String, String> snapshot;
	private Long checkNum;
	private Long term;
	
	public Snapshot(Map<String, String> snapshot, Long checkNum, Long term) {
		this.snapshot = snapshot;
		this.checkNum = checkNum;
		this.term = term;
	}
	
	public Map<String, String> getSnapshot() {
		return this.snapshot;
	}
	
	public Long getCheckNum() {
		return this.checkNum;
	}
	
	public Long getTerm() {
		return term;
	}

}
